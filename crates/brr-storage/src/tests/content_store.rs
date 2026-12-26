//! Integration tests for ContentStore (content-addressable store operations and downloads).

use std::fs;
use std::path::Path;
use std::sync::Arc;

use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use sha2::Digest;
use tempfile::TempDir;

use crate::keyspace_store::{ContentStore, DownloadError, DownloadMode, Downloader};
use crate::manifest::{FileInfo, Sha256Digest};

fn make_file_info(data: &[u8], filename: &str) -> FileInfo {
    let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(data));
    let url = format!("file:///path/{}", filename);
    FileInfo::with_digest(&url, checksum, data.len() as u64).unwrap()
}

/// Pairs a [`ContentStore`] with the [`Downloader`] that fills it, exposing
/// the small slice of their combined surface these integration tests use.
/// Keeps each test focused on behaviour rather than on threading the store
/// through every downloader call.
struct Harness {
    store: ContentStore,
    downloader: Downloader,
    progress: brr_metrics::storage::KeyspaceFetchProgress,
}

impl Harness {
    fn new(temp: &TempDir) -> Self {
        Self {
            store: ContentStore::new(temp.path().join("store"), temp.path().join("staging")),
            downloader: Downloader::new(),
            progress: brr_metrics::storage::KeyspaceFetchProgress::new("test"),
        }
    }

    fn set_object_store(&mut self, store: Arc<dyn ObjectStore>) {
        self.downloader.set_object_store(store);
    }

    fn set_options(&mut self, options: crate::keyspace_store::DownloadOptions) {
        self.downloader.set_options(options);
    }

    fn set_range_budget(&mut self, budget: Arc<tokio::sync::Semaphore>) {
        self.downloader.set_range_budget(budget);
    }

    fn set_verify_budget(&mut self, budget: Arc<tokio::sync::Semaphore>) {
        self.downloader.set_verify_budget(budget);
    }

    async fn ensure_files(
        &self,
        files: &[&FileInfo],
        concurrency: usize,
    ) -> Result<usize, DownloadError> {
        self.downloader
            .ensure_files_with_concurrency(&self.store, files, concurrency)
            .await
    }

    async fn ensure_files_with_mode(
        &self,
        files: &[&FileInfo],
        mode: DownloadMode,
    ) -> Result<usize, DownloadError> {
        self.downloader
            .ensure_files(&self.store, files, mode, &self.progress)
            .await
    }

    async fn download(
        &self,
        file: &FileInfo,
    ) -> Result<(std::path::PathBuf, Sha256Digest), DownloadError> {
        self.downloader.download(&self.store, file).await
    }

    fn contains(&self, file: &FileInfo) -> bool {
        self.store.contains(file)
    }

    fn file_path(&self, file: &FileInfo) -> std::path::PathBuf {
        self.store.file_path(file)
    }

    fn gc_orphaned_files(
        &self,
        live: &std::collections::HashSet<Sha256Digest>,
    ) -> std::io::Result<crate::keyspace_store::GcOutcome> {
        self.store.gc_orphaned_files(live)
    }

    fn staging_dir(&self) -> &std::path::Path {
        self.store.staging_dir()
    }
}

/// Helper to create a test harness.
fn create_test_store(temp: &TempDir) -> Harness {
    Harness::new(temp)
}

/// Helper to create a harness backed by an InMemory object store.
fn create_object_store_test(temp: &TempDir) -> (Harness, Arc<InMemory>) {
    let obj_store = Arc::new(InMemory::new());
    let mut store = create_test_store(temp);
    store.set_object_store(obj_store.clone());
    (store, obj_store)
}

/// Put content into an InMemory object store and return a FileInfo with an
/// s3:// URL that the ContentStore download path will resolve.
async fn put_object(obj_store: &InMemory, obj_path: &str, content: &[u8]) -> FileInfo {
    obj_store
        .put(
            &ObjPath::from(obj_path),
            PutPayload::from_bytes(content.to_vec().into()),
        )
        .await
        .unwrap();

    // ContentStore parses url.path() via ObjPath::parse, so the URL path
    // must match the object path we stored.
    let url = format!("s3://test-bucket/{}", obj_path);
    let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(content));
    FileInfo::with_digest(&url, checksum, content.len() as u64).unwrap()
}

#[test]
fn test_content_store_file_path() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    let file = make_file_info(b"test", "test.sst");

    let path = store.file_path(&file);
    assert!(path.to_string_lossy().ends_with(".sst"));
    assert!(path.to_string_lossy().contains(file.checksum_hex()));
}

// Note: ContentStore::insert tests live in keyspace_store::content_store::tests.

// ========================================================================
// Download Tests
// ========================================================================

fn create_test_files(dir: &Path, count: usize) -> Vec<FileInfo> {
    let mut files = Vec::with_capacity(count);
    for i in 0..count {
        let filename = format!("file_{}.sst", i);
        let path = dir.join(&filename);
        let content = format!("content {}", i);
        fs::write(&path, &content).unwrap();

        let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(content.as_bytes()));
        let url = format!("file://{}", path.display());
        files.push(FileInfo::with_digest(&url, checksum, content.len() as u64).unwrap());
    }
    files
}

#[tokio::test]
async fn test_ensure_files_downloads_missing() {
    let source_dir = TempDir::new().unwrap();
    let temp = TempDir::new().unwrap();

    let files = create_test_files(source_dir.path(), 3);
    let file_refs: Vec<_> = files.iter().collect();

    let store = create_test_store(&temp);

    // All files should be downloaded (none in store yet)
    let downloaded_count = store.ensure_files(&file_refs, 8).await.unwrap();
    assert_eq!(downloaded_count, 3);

    // All files should now be in store
    for file in &files {
        assert!(store.contains(file));
    }
}

#[tokio::test]
async fn test_ensure_files_skips_existing() {
    let source_dir = TempDir::new().unwrap();
    let temp = TempDir::new().unwrap();
    let store_dir = temp.path().join("store");

    let files = create_test_files(source_dir.path(), 3);
    let file_refs: Vec<_> = files.iter().collect();

    let store = create_test_store(&temp);

    // Pre-populate one file in store
    fs::create_dir_all(&store_dir).unwrap();
    let content = fs::read_to_string(source_dir.path().join("file_1.sst")).unwrap();
    fs::write(store.file_path(&files[1]), content).unwrap();

    // Only 2 files should be downloaded (1 already in store)
    let downloaded_count = store.ensure_files(&file_refs, 8).await.unwrap();
    assert_eq!(downloaded_count, 2);

    // All files should now be in store
    for file in &files {
        assert!(store.contains(file));
    }
}

#[tokio::test]
async fn test_ensure_files_empty() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);

    // No files to ensure
    let downloaded_count = store.ensure_files(&[], 8).await.unwrap();
    assert_eq!(downloaded_count, 0);
}

#[tokio::test]
async fn test_ensure_files_zero_concurrency_defaults_to_one() {
    let source_dir = TempDir::new().unwrap();
    let temp = TempDir::new().unwrap();

    let files = create_test_files(source_dir.path(), 2);
    let file_refs: Vec<_> = files.iter().collect();
    let store = create_test_store(&temp);

    // concurrency=0 should clamp to 1 instead of panicking.
    let downloaded_count = store.ensure_files(&file_refs, 0).await.unwrap();
    assert_eq!(downloaded_count, 2);
}

/// Downloads 50 files with concurrency=32 (more parallelism than files).
/// Verifies every file lands in the store with the right content and that a
/// second pass skips all of them.
#[tokio::test]
async fn test_ensure_files_high_concurrency_all_correct() {
    let source_dir = TempDir::new().unwrap();
    let temp = TempDir::new().unwrap();

    let file_count = 50;
    let files = create_test_files(source_dir.path(), file_count);
    let file_refs: Vec<_> = files.iter().collect();
    let store = create_test_store(&temp);

    let downloaded = store.ensure_files(&file_refs, 32).await.unwrap();
    assert_eq!(
        downloaded, file_count,
        "all files should be freshly downloaded"
    );

    // Verify every file is present and readable in the store.
    for fi in &files {
        assert!(store.contains(fi), "store missing {}", fi.checksum_hex());
    }

    // Second pass: nothing to download.
    let second = store.ensure_files(&file_refs, 32).await.unwrap();
    assert_eq!(second, 0, "second pass should skip all cached files");
}

/// Two FileInfo entries with the same checksum (identical content) are
/// submitted to ensure_files together.  Both futures target the same staging
/// path and the same store slot; the implementation must handle this without
/// errors and leave the file in the store.
#[tokio::test]
async fn test_ensure_files_shared_checksum_no_error() {
    let source_dir = TempDir::new().unwrap();
    let temp = TempDir::new().unwrap();

    let content = b"identical content shared by two FileInfos";
    let path1 = source_dir.path().join("dup_a.sst");
    let path2 = source_dir.path().join("dup_b.sst");
    fs::write(&path1, content).unwrap();
    fs::write(&path2, content).unwrap();

    let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(content));
    let url1 = format!("file://{}", path1.display());
    let url2 = format!("file://{}", path2.display());
    let fi1 = FileInfo::with_digest(&url1, checksum.clone(), content.len() as u64).unwrap();
    let fi2 = FileInfo::with_digest(&url2, checksum, content.len() as u64).unwrap();

    // Sanity: both resolve to the same store slot.
    assert_eq!(fi1.checksum_hex(), fi2.checksum_hex());

    let store = create_test_store(&temp);
    let result = store.ensure_files(&[&fi1, &fi2], 4).await;

    assert!(
        result.is_ok(),
        "ensure_files must not error on shared checksum: {:?}",
        result
    );
    assert!(store.contains(&fi1), "store must contain the shared file");
}

// ========================================================================
// Resilience Tests
// ========================================================================

/// ensure_files continues past individual failures: 3 files, middle one has
/// a nonexistent source. Files 1 and 3 should still land in the store.
#[tokio::test]
async fn test_ensure_files_continues_past_individual_failures() {
    let source_dir = TempDir::new().unwrap();
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);

    // Create good files 0 and 2
    let content_0 = b"good file zero";
    let path_0 = source_dir.path().join("good_0.sst");
    fs::write(&path_0, content_0).unwrap();
    let fi_0 = FileInfo::with_digest(
        &format!("file://{}", path_0.display()),
        Sha256Digest::from_hash(sha2::Sha256::digest(content_0)),
        content_0.len() as u64,
    )
    .unwrap();

    let content_2 = b"good file two";
    let path_2 = source_dir.path().join("good_2.sst");
    fs::write(&path_2, content_2).unwrap();
    let fi_2 = FileInfo::with_digest(
        &format!("file://{}", path_2.display()),
        Sha256Digest::from_hash(sha2::Sha256::digest(content_2)),
        content_2.len() as u64,
    )
    .unwrap();

    // Bad file: nonexistent source
    let fi_bad = FileInfo::with_digest(
        "file:///nonexistent/bad.sst",
        Sha256Digest::from_hash(sha2::Sha256::digest(b"whatever")),
        7,
    )
    .unwrap();

    let result = store.ensure_files(&[&fi_0, &fi_bad, &fi_2], 8).await;

    // Should return an error (the bad file failed)
    assert!(result.is_err(), "should report the failed file");

    // But files 0 and 2 should still be in store
    assert!(
        store.contains(&fi_0),
        "good file 0 should be in store despite sibling failure"
    );
    assert!(
        store.contains(&fi_2),
        "good file 2 should be in store despite sibling failure"
    );
}

/// A file with the wrong checksum fails with a Verification error. Checksum
/// mismatches are retryable (possible transport corruption), but when the
/// source data is persistently wrong all retries exhaust and the final error
/// is still Verification.
#[tokio::test]
async fn test_verification_error_exhausts_retries() {
    let source_dir = TempDir::new().unwrap();
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);

    let actual_content = b"the real content";
    let path = source_dir.path().join("mismatch.sst");
    fs::write(&path, actual_content).unwrap();

    // Create FileInfo with wrong checksum (digest of different data)
    let wrong_checksum = Sha256Digest::from_hash(sha2::Sha256::digest(b"different data"));
    let fi = FileInfo::with_digest(
        &format!("file://{}", path.display()),
        wrong_checksum,
        actual_content.len() as u64,
    )
    .unwrap();

    let result = store.ensure_files(&[&fi], 1).await;
    assert!(result.is_err());
    assert!(
        matches!(result.unwrap_err(), DownloadError::Verification(_)),
        "should be a Verification error"
    );
}

/// Unit test for is_retryable on each error variant.
#[test]
fn test_is_retryable() {
    use std::io;

    // Retryable variants
    let io_err = DownloadError::Io(io::Error::other("disk"));
    assert!(io_err.is_retryable(), "Io should be retryable");

    let file_err = DownloadError::FileError {
        path: "/tmp/x".into(),
        source: io::Error::new(io::ErrorKind::NotFound, "gone"),
    };
    assert!(file_err.is_retryable(), "FileError should be retryable");

    let obj_err = DownloadError::ObjectStoreError {
        url: "s3://b/k".into(),
        error: "timeout".into(),
    };
    assert!(
        obj_err.is_retryable(),
        "ObjectStoreError should be retryable"
    );

    // Verification is retryable (checksum mismatch may be transport corruption)
    let verify_err =
        DownloadError::Verification(crate::keyspace_store::VerificationError::ChecksumMismatch {
            expected: Sha256Digest::from_hash(sha2::Sha256::digest(b"a")),
            actual: Sha256Digest::from_hash(sha2::Sha256::digest(b"b")),
        });
    assert!(
        verify_err.is_retryable(),
        "Verification should be retryable"
    );

    let scheme_err = DownloadError::UnsupportedScheme("ftp".into());
    assert!(
        !scheme_err.is_retryable(),
        "UnsupportedScheme should not be retryable"
    );

    let url_err = DownloadError::InvalidUrl("not-a-url".into());
    assert!(
        !url_err.is_retryable(),
        "InvalidUrl should not be retryable"
    );
}

// ========================================================================
// Object Store (ranged download) Tests
// ========================================================================

/// Basic ranged download: small file that fits in a single chunk.
#[tokio::test]
async fn test_object_store_download_small_file() {
    let temp = TempDir::new().unwrap();
    let (store, obj_store) = create_object_store_test(&temp);

    let content = b"small object content";
    let fi = put_object(&obj_store, "data/small.sst", content).await;

    let (dest, digest) = store.download(&fi).await.unwrap();
    assert_eq!(fs::read(&dest).unwrap(), content);
    assert_eq!(digest, fi.checksum);
}

/// Ranged download of a file larger than the 8 MiB chunk size, ensuring
/// sequential get_range calls are stitched together in offset order.
#[tokio::test]
async fn test_object_store_download_multi_chunk() {
    let temp = TempDir::new().unwrap();
    let (store, obj_store) = create_object_store_test(&temp);

    // 40 MiB -> 5 chunks. The inline hash should match after the sequential
    // ranged download.
    let size = 40 * 1024 * 1024;
    let content: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
    let fi = put_object(&obj_store, "data/big.sst", &content).await;

    let (dest, digest) = store.download(&fi).await.unwrap();
    let downloaded = fs::read(&dest).unwrap();
    assert_eq!(downloaded.len(), size, "downloaded size mismatch");
    assert_eq!(digest, fi.checksum, "hash mismatch after chunked download");
    assert_eq!(downloaded, content, "content mismatch");
}

/// Ranged download of a file whose size is exactly a multiple of the chunk
/// size (no partial final chunk).
#[tokio::test]
async fn test_object_store_download_exact_chunk_boundary() {
    let temp = TempDir::new().unwrap();
    let (store, obj_store) = create_object_store_test(&temp);

    // Exactly 32 MiB → 2 full chunks, no remainder.
    let size = 32 * 1024 * 1024;
    let content: Vec<u8> = (0..size).map(|i| (i % 199) as u8).collect();
    let fi = put_object(&obj_store, "data/exact.sst", &content).await;

    let (dest, digest) = store.download(&fi).await.unwrap();
    assert_eq!(fs::read(&dest).unwrap().len(), size);
    assert_eq!(digest, fi.checksum);
}

/// Heterogeneous file sizes go through `ensure_files` without
/// corruption: the largest-first sort changes scheduling order but
/// must not affect outcome — every file lands in the store with the
/// right checksum. (The sort is a scheduling optimization; verifying
/// the production schedule itself requires an instrumented
/// `ObjectStore` and is not exercised here.)
#[tokio::test]
async fn test_ensure_files_with_heterogeneous_sizes() {
    let temp = TempDir::new().unwrap();
    let (store, obj_store) = create_object_store_test(&temp);

    let small = put_object(&obj_store, "data/s.sst", &vec![1u8; 1024]).await;
    let large = put_object(&obj_store, "data/l.sst", &vec![2u8; 100 * 1024]).await;
    let mid = put_object(&obj_store, "data/m.sst", &vec![3u8; 10 * 1024]).await;

    let count = store
        .ensure_files(&[&small, &large, &mid], 1)
        .await
        .unwrap();
    assert_eq!(count, 3);
    assert!(store.contains(&small));
    assert!(store.contains(&large));
    assert!(store.contains(&mid));
}

/// Empty file (0 bytes) — the loop should not execute any get_range calls.
#[tokio::test]
async fn test_object_store_download_empty_file() {
    let temp = TempDir::new().unwrap();
    let (store, obj_store) = create_object_store_test(&temp);

    let fi = put_object(&obj_store, "data/empty.sst", b"").await;

    let (dest, digest) = store.download(&fi).await.unwrap();
    assert_eq!(fs::read(&dest).unwrap().len(), 0);
    assert_eq!(digest, fi.checksum);
}

/// ensure_files end-to-end through the object store path: download, verify,
/// and add to store.
#[tokio::test]
async fn test_object_store_ensure_files() {
    let temp = TempDir::new().unwrap();
    let (store, obj_store) = create_object_store_test(&temp);

    let fi_a = put_object(&obj_store, "data/a.sst", b"file-a-content").await;
    let fi_b = put_object(&obj_store, "data/b.sst", b"file-b-content").await;

    let downloaded = store.ensure_files(&[&fi_a, &fi_b], 4).await.unwrap();
    assert_eq!(downloaded, 2);
    assert!(store.contains(&fi_a));
    assert!(store.contains(&fi_b));

    // Second call should skip both
    let again = store.ensure_files(&[&fi_a, &fi_b], 4).await.unwrap();
    assert_eq!(again, 0);
}

/// Checksum mismatch on object store download is detected and reported.
#[tokio::test]
async fn test_object_store_checksum_mismatch() {
    let temp = TempDir::new().unwrap();
    let (store, obj_store) = create_object_store_test(&temp);

    // Put content but create FileInfo with wrong checksum
    obj_store
        .put(
            &ObjPath::from("data/bad.sst"),
            PutPayload::from_bytes(b"actual content".to_vec().into()),
        )
        .await
        .unwrap();

    let wrong_checksum = Sha256Digest::from_hash(sha2::Sha256::digest(b"different"));
    let fi = FileInfo::with_digest("s3://test-bucket/data/bad.sst", wrong_checksum, 14).unwrap();

    let result = store.ensure_files(&[&fi], 1).await;
    assert!(matches!(
        result.unwrap_err(),
        DownloadError::Verification(_)
    ));
}

/// Nonexistent object returns an error.
#[tokio::test]
async fn test_object_store_download_not_found() {
    let temp = TempDir::new().unwrap();
    let (store, _obj_store) = create_object_store_test(&temp);

    let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(b"x"));
    let fi = FileInfo::with_digest("s3://test-bucket/data/missing.sst", checksum, 1).unwrap();

    let result = store.download(&fi).await;
    assert!(matches!(
        result.unwrap_err(),
        DownloadError::ObjectStoreError { .. }
    ));
}

#[test]
fn test_gc_orphaned_files_when_store_path_is_not_a_directory() {
    let temp = TempDir::new().unwrap();
    let store_path = temp.path().join("store");
    let staging_path = temp.path().join("staging");

    // A plain file at the store path makes read_dir() fail with a non-NotFound error.
    fs::write(&store_path, b"not a directory").unwrap();

    let store = ContentStore::new(store_path, staging_path);
    let result = store.gc_orphaned_files(&std::collections::HashSet::new());

    assert!(
        result.is_err(),
        "an unreadable store directory should surface as an error so the coordinator retries"
    );
}

#[test]
fn test_gc_orphaned_files_keeps_entry_when_remove_fails() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);

    let store_dir = temp.path().join("store");
    fs::create_dir_all(&store_dir).unwrap();

    // Create a directory named as a valid checksum + .sst extension.
    // gc_orphaned_files will attempt remove_file(), which fails on directories.
    let digest = Sha256Digest::from_hash(sha2::Sha256::digest(b"orphan-dir"));
    let orphan_dir = store_dir.join(format!("{}.sst", digest.hex()));
    fs::create_dir_all(&orphan_dir).unwrap();

    let result = store.gc_orphaned_files(&std::collections::HashSet::new());

    assert!(
        result.is_err(),
        "delete attempt on a directory should surface as an error"
    );
    assert!(orphan_dir.exists());
}

// ========================================================================
// Per-chunk retry on transient S3 failures
// ========================================================================

/// A wrapper around an `InMemory` object store that fails the first
/// `failures_remaining` calls to `get_opts` with a `Generic` body-decode
/// error, then delegates normally. Models the "error decoding response
/// body" failures we observed from the AWS S3 client when TLS/HTTP
/// connections drop mid-stream.
mod flaky_store {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use async_trait::async_trait;
    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
    };

    pub(super) struct FlakyStore {
        inner: Arc<InMemory>,
        failures_remaining: AtomicUsize,
    }

    impl FlakyStore {
        pub(super) fn new(inner: Arc<InMemory>, failures: usize) -> Self {
            Self {
                inner,
                failures_remaining: AtomicUsize::new(failures),
            }
        }

        pub(super) fn remaining_failures(&self) -> usize {
            self.failures_remaining.load(Ordering::SeqCst)
        }
    }

    impl std::fmt::Debug for FlakyStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("FlakyStore")
                .field("remaining", &self.remaining_failures())
                .finish()
        }
    }

    impl std::fmt::Display for FlakyStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FlakyStore({:?})", self.inner)
        }
    }

    #[async_trait]
    impl ObjectStore for FlakyStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
            if options.range.is_none() || options.head {
                return self.inner.get_opts(location, options).await;
            }

            // Atomically consume one of the budgeted failures, if any.
            let should_fail = self
                .failures_remaining
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                    if n == 0 {
                        None
                    } else {
                        Some(n - 1)
                    }
                })
                .is_ok();
            if should_fail {
                return Err(object_store::Error::Generic {
                    store: "flaky",
                    source: "error decoding response body".into(),
                });
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, Result<Path>>,
        ) -> BoxStream<'static, Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }
}

/// Transient body-decode errors are absorbed by the per-chunk retry: a
/// multi-chunk download still completes correctly when several initial
/// fetches fail.
#[tokio::test]
async fn test_object_store_recovers_from_chunk_failures() {
    let temp = TempDir::new().unwrap();
    let inner = Arc::new(InMemory::new());

    // ~5 chunks at 8 MiB each so multiple range requests are exercised.
    let size = 40 * 1024 * 1024;
    let content: Vec<u8> = (0u64..size as u64)
        .map(|i| (i.wrapping_mul(31) % 251) as u8)
        .collect();
    let obj_path = "data/flaky.sst";
    inner
        .put(
            &ObjPath::from(obj_path),
            PutPayload::from_bytes(content.clone().into()),
        )
        .await
        .unwrap();

    // Inject 3 failures; chunk retry budget is 5 per chunk so this stays
    // well within budget and never invokes the outer per-file retry.
    let flaky = Arc::new(flaky_store::FlakyStore::new(inner, 3));

    let store = ContentStore::new(temp.path().join("store"), temp.path().join("staging"));
    let mut downloader = Downloader::new();
    downloader.set_object_store(flaky.clone());

    let url = format!("s3://test-bucket/{}", obj_path);
    let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(&content));
    let fi = FileInfo::with_digest(&url, checksum, content.len() as u64).unwrap();

    let (dest, digest) = downloader
        .download(&store, &fi)
        .await
        .expect("download should succeed");
    assert_eq!(flaky.remaining_failures(), 0);
    assert_eq!(fs::read(&dest).unwrap(), content, "content mismatch");
    assert_eq!(digest, fi.checksum);
}

/// Failures that exceed every retry budget surface to the caller as an
/// `ObjectStoreError`.
#[tokio::test]
async fn test_object_store_chunk_retries_have_a_ceiling() {
    let temp = TempDir::new().unwrap();
    let inner = Arc::new(InMemory::new());

    let content = b"flaky payload that never finishes".to_vec();
    let obj_path = "data/never-finishes.sst";
    inner
        .put(
            &ObjPath::from(obj_path),
            PutPayload::from_bytes(content.clone().into()),
        )
        .await
        .unwrap();

    // 3 outer retries × (1 + 5) chunk attempts = 18 max; 30 keeps the
    // store flaky throughout.
    let flaky = Arc::new(flaky_store::FlakyStore::new(inner, 30));
    let store = ContentStore::new(temp.path().join("store"), temp.path().join("staging"));
    let mut downloader = Downloader::new();
    downloader.set_object_store(flaky);

    let url = format!("s3://test-bucket/{}", obj_path);
    let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(&content));
    let fi = FileInfo::with_digest(&url, checksum, content.len() as u64).unwrap();

    let result = downloader
        .ensure_files_with_concurrency(&store, &[&fi], 1)
        .await;
    let err = result.expect_err("download must fail when failures exceed retry budget");
    assert!(matches!(err, DownloadError::ObjectStoreError { .. }));
}

// ========================================================================
// Pipeline behavior: intra-file fanout, post-write verification
// ========================================================================

/// Intra-file fanout: a file larger than a single range size is split into
/// multiple GETs that write at distinct offsets. The reassembled file must
/// equal the source bytes byte-for-byte.
#[tokio::test]
async fn test_intra_file_fanout_reassembles_correctly() {
    use crate::keyspace_store::DownloadOptions;

    let temp = TempDir::new().unwrap();
    let obj_store = Arc::new(InMemory::new());

    // 10 MiB of pseudo-random data so off-by-one writes are visible.
    let size = 10 * 1024 * 1024;
    let content: Vec<u8> = (0u64..size as u64)
        .map(|i| (i.wrapping_mul(2654435761) % 251) as u8)
        .collect();

    let obj_path = "data/fanout.sst";
    obj_store
        .put(
            &ObjPath::from(obj_path),
            PutPayload::from_bytes(content.clone().into()),
        )
        .await
        .unwrap();

    let mut store = create_test_store(&temp);
    store.set_object_store(obj_store);
    // Small range size + non-trivial fanout exercises multi-range concurrent
    // writes.
    store.set_options(DownloadOptions {
        startup_file_concurrency: 4,
        steady_state_file_concurrency: 4,
        range_size_bytes: std::num::NonZeroU64::new(1024 * 1024).unwrap(),
        intra_file_fanout: 4,
        steady_state_intra_file_fanout: None,
    });

    let url = format!("s3://bucket/{}", obj_path);
    let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(&content));
    let fi = FileInfo::with_digest(&url, checksum, content.len() as u64).unwrap();

    let downloaded = store.ensure_files(&[&fi], 1).await.unwrap();
    assert_eq!(downloaded, 1);

    let on_disk = fs::read(store.file_path(&fi)).unwrap();
    assert_eq!(on_disk.len(), content.len(), "file size mismatch");
    assert_eq!(on_disk, content, "byte content mismatch after fanout");
}

/// A file smaller than the configured range size degenerates to a single
/// GET. Intra-file fanout has no observable effect; the result is identical
/// to the multi-range path.
#[tokio::test]
async fn test_small_file_single_range() {
    use crate::keyspace_store::DownloadOptions;

    let temp = TempDir::new().unwrap();
    let obj_store = Arc::new(InMemory::new());

    let content = b"small file (under one range)";
    let obj_path = "data/small.sst";
    obj_store
        .put(
            &ObjPath::from(obj_path),
            PutPayload::from_bytes(bytes::Bytes::from_static(content)),
        )
        .await
        .unwrap();

    let mut store = create_test_store(&temp);
    store.set_object_store(obj_store);
    store.set_options(DownloadOptions {
        startup_file_concurrency: 4,
        steady_state_file_concurrency: 4,
        // Range size much larger than file -> single range.
        range_size_bytes: std::num::NonZeroU64::new(16 * 1024 * 1024).unwrap(),
        intra_file_fanout: 8,
        steady_state_intra_file_fanout: None,
    });

    let url = format!("s3://bucket/{}", obj_path);
    let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(content));
    let fi = FileInfo::with_digest(&url, checksum, content.len() as u64).unwrap();

    store.ensure_files(&[&fi], 1).await.unwrap();
    let on_disk = fs::read(store.file_path(&fi)).unwrap();
    assert_eq!(on_disk, content);
}

/// Post-write verification: a corrupted body that survives the fetch must
/// be caught by the SHA-256 pass and the staging copy deleted before the
/// retry path runs.
#[tokio::test]
async fn test_checksum_mismatch_deletes_staging_and_retries() {
    let temp = TempDir::new().unwrap();
    let mut store = create_test_store(&temp);

    let obj_store = Arc::new(InMemory::new());
    let actual = b"on-server bytes";
    obj_store
        .put(
            &ObjPath::from("/path/mismatch.sst"),
            PutPayload::from_bytes(bytes::Bytes::from_static(actual)),
        )
        .await
        .unwrap();
    store.set_object_store(obj_store);

    // FileInfo declares the size of `actual` but the checksum of `b"wrong"`
    // so the post-write SHA pass will reject every attempt.
    let wrong_checksum = Sha256Digest::from_hash(sha2::Sha256::digest(b"wrong content"));
    let fi = FileInfo::with_digest(
        "s3://bucket/path/mismatch.sst",
        wrong_checksum,
        actual.len() as u64,
    )
    .unwrap();

    let err = store
        .ensure_files(&[&fi], 1)
        .await
        .expect_err("checksum mismatch must surface after retries exhaust");
    assert!(matches!(
        err,
        DownloadError::Verification(
            crate::keyspace_store::VerificationError::ChecksumMismatch { .. }
        )
    ));

    // Staging file must not survive a verification failure.
    let staging_path = store.staging_dir().join(fi.store_filename());
    assert!(
        !staging_path.exists(),
        "staging file must be deleted after checksum mismatch, but {} exists",
        staging_path.display()
    );
    // And the store must not have the bad file either.
    assert!(!store.contains(&fi));
}

/// Generate a `downloads` keyspace manifest whose `file_count` SST files live
/// in `inner` under `{version}/`, as the gated coordinator tests fetch them.
async fn remote_manifest(
    source: &Path,
    inner: &InMemory,
    version: &str,
    seed: u64,
    file_count: u32,
) -> crate::manifest::KeyspaceManifest {
    use brr_testgen::{generate_test_data, TestDataConfig};

    let generated = generate_test_data(
        source,
        &TestDataConfig {
            keyspace: "downloads".to_string(),
            num_keys: 128,
            num_slot_groups: file_count,
            value_size: Some(1024),
            version: version.to_string(),
            seed,
            ..Default::default()
        },
    )
    .unwrap();
    // Testgen depends on the non-test build of this crate; deserialize
    // into this test build's manifest type at the fixture boundary.
    let mut manifest: crate::manifest::KeyspaceManifest =
        serde_json::from_str(&generated.manifest.to_json().unwrap()).unwrap();
    let mut count = 0;
    for group in &mut manifest.slot_groups {
        for file in &mut group.base {
            let content = fs::read(file.url().to_file_path().unwrap()).unwrap();
            *file = put_object(inner, &format!("{version}/{count}.sst"), &content).await;
            count += 1;
        }
    }
    assert_eq!(count, file_count);
    manifest
}

/// Exercise the complete coordinator path: initial manifest -> startup
/// downloads -> ready -> replacement manifest -> steady-state downloads.
/// GETs park at a gate so each phase must reach its expected concurrency
/// before any requests complete; their peak remains checked through activation.
async fn assert_coordinator_download_concurrency(
    mut config: crate::StorageConfig,
    file_count: u32,
    startup_concurrency: usize,
    steady_concurrency: usize,
) {
    use std::time::Duration;

    use tokio::sync::Semaphore;
    use tokio::time::timeout;

    const DEADLINE: Duration = Duration::from_secs(60);

    let temp = TempDir::new().unwrap();
    let inner = Arc::new(InMemory::new());
    let gate = Arc::new(Semaphore::new(0));
    let probe = Arc::new(
        concurrency_probe_store::ConcurrencyProbeStore::with_get_gate(inner.clone(), gate.clone()),
    );
    let startup = remote_manifest(&temp.path().join("v1"), &inner, "v1", 42, file_count).await;
    let update = remote_manifest(&temp.path().join("v2"), &inner, "v2", 43, file_count).await;
    let manifest_dir = temp.path().join("manifests");
    fs::create_dir(&manifest_dir).unwrap();
    let manifest_path = manifest_dir.join("downloads.json");
    fs::write(&manifest_path, startup.to_json().unwrap()).unwrap();

    let range_size = config.download_range_size_bytes.get();
    // Aligned ranges have identical boundaries in buffered and direct I/O.
    assert_eq!(range_size % 4096, 0);
    config.manifest_path = manifest_dir.to_string_lossy().into_owned();
    config.data_dir = temp.path().join("data");
    config.poll_interval_secs = 1;
    let coord = Arc::new(crate::Coordinator::new(config).with_object_store(probe.clone()));
    coord.start().await.unwrap();

    for (manifest, expected) in [
        (&startup, startup_concurrency),
        (&update, steady_concurrency),
    ] {
        let version = manifest.version.as_str();
        let request_count: usize = manifest
            .slot_groups
            .iter()
            .flat_map(|group| &group.base)
            .map(|file| file.size_bytes.div_ceil(range_size).max(1) as usize)
            .sum();
        assert!(
            request_count > expected,
            "fixture must exceed the tested concurrency"
        );
        timeout(DEADLINE, async {
            while probe.max_in_flight() < expected {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("version {version} must reach concurrency {expected}"));
        // Keep the first wave parked while remaining staging opens run.
        // Any additional GET would exceed the configured concurrency.
        assert!(
            timeout(Duration::from_millis(100), async {
                while probe.max_in_flight() <= expected {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .is_err(),
            "version {version} exceeded its concurrency limit {expected}"
        );
        // Release exactly this version's GETs. The next version will
        // park at the same gate until its concurrency has been observed.
        gate.add_permits(request_count);
        timeout(DEADLINE, async {
            if version == "v1" {
                coord.wait_for_initial_reconcile().await;
            } else {
                while coord
                    .get_store("downloads")
                    .unwrap()
                    .current_version()
                    .as_deref()
                    != Some(version)
                {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        })
        .await
        .expect("all downloads must finish and activate the version");
        assert_eq!(probe.max_in_flight(), expected, "version {version}");
        assert_eq!(
            gate.available_permits(),
            0,
            "every fixture range must be fetched"
        );

        if version == "v1" {
            probe.reset_max_in_flight();
            // Atomic publication keeps the poller from seeing partial JSON.
            let pending = manifest_dir.join("downloads.pending");
            fs::write(&pending, update.to_json().unwrap()).unwrap();
            fs::rename(pending, &manifest_path).unwrap();
        }
    }
    coord.stop();
}

/// While an update's downloads are in flight, the shard has not progressed:
/// polls that keep finding the same pending work must not reset
/// `coordinator.progress_age_seconds`, or a hung download would never alert.
/// It resets once the update lands and a pass finds nothing left to do.
#[tokio::test]
async fn test_progress_age_grows_while_an_update_is_in_flight() {
    use std::time::Duration;

    use tokio::sync::Semaphore;
    use tokio::time::timeout;

    const DEADLINE: Duration = Duration::from_secs(60);
    const POLL: Duration = Duration::from_secs(2);
    let temp = TempDir::new().unwrap();
    let inner = Arc::new(InMemory::new());
    let gate = Arc::new(Semaphore::new(0));
    let probe = Arc::new(
        concurrency_probe_store::ConcurrencyProbeStore::with_get_gate(inner.clone(), gate.clone()),
    );
    let startup = remote_manifest(&temp.path().join("v1"), &inner, "v1", 42, 1).await;
    let update = remote_manifest(&temp.path().join("v2"), &inner, "v2", 43, 1).await;
    let manifest_dir = temp.path().join("manifests");
    fs::create_dir(&manifest_dir).unwrap();
    let manifest_path = manifest_dir.join("downloads.json");
    fs::write(&manifest_path, startup.to_json().unwrap()).unwrap();

    let config = crate::StorageConfig {
        manifest_path: manifest_dir.to_string_lossy().into_owned(),
        data_dir: temp.path().join("data"),
        poll_interval_secs: POLL.as_secs(),
        ..Default::default()
    };
    let coord = Arc::new(crate::Coordinator::new(config).with_object_store(probe.clone()));
    coord.start().await.unwrap();
    gate.add_permits(1024);
    timeout(DEADLINE, coord.wait_for_initial_reconcile())
        .await
        .expect("v1 must load");
    timeout(DEADLINE, async {
        while coord.time_since_progress() > Duration::from_secs(1) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a pass with nothing left to do must stamp progress");

    gate.forget_permits(gate.available_permits());
    probe.reset_max_in_flight();
    let pending = manifest_dir.join("downloads.pending");
    fs::write(&pending, update.to_json().unwrap()).unwrap();
    fs::rename(pending, &manifest_path).unwrap();
    timeout(DEADLINE, async {
        while probe.max_in_flight() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("v2's download must start and park at the gate");

    // Only a pass with nothing left to do stamps progress, so the latest stamp
    // is an idle v1 pass from a poll before the one that found v2: most of a
    // poll interval ago. A stamp when v2's update starts would leave it near
    // zero. A v1 poll that raced the publish still stamps a full poll earlier.
    let parked = coord.time_since_progress();
    assert!(
        parked >= POLL / 2,
        "starting v2's update must not stamp progress (age {parked:?})"
    );
    // Several polls go by while the download stays parked.
    tokio::time::sleep(POLL * 2 + POLL / 4).await;
    assert!(
        coord.time_since_progress() >= parked + POLL * 2,
        "progress must not reset while an update is in flight"
    );
    assert_eq!(
        coord
            .get_store("downloads")
            .unwrap()
            .current_version()
            .as_deref(),
        Some("v1")
    );

    gate.add_permits(1024);
    timeout(DEADLINE, async {
        while coord.time_since_progress() > Duration::from_secs(1)
            || coord
                .get_store("downloads")
                .unwrap()
                .current_version()
                .as_deref()
                != Some("v2")
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("progress must reset once v2 lands");
    coord.stop();
}

#[tokio::test]
async fn test_coordinator_switches_to_configured_steady_state_download_concurrency() {
    // Each file fits in one range, isolating file concurrency. Include zero
    // and a steady-state value above startup to catch clamping and miswiring.
    for steady_concurrency in [0, 1, 3, 7] {
        assert_coordinator_download_concurrency(
            crate::StorageConfig {
                download_concurrency: 5,
                download_concurrency_steady_state: steady_concurrency,
                download_range_size_bytes: std::num::NonZeroU64::new(1024 * 1024).unwrap(),
                download_intra_file_fanout: 1,
                download_global_range_concurrency: 16,
                ..Default::default()
            },
            8,
            5,
            steady_concurrency.max(1),
        )
        .await;
    }
}

#[tokio::test]
async fn test_coordinator_switches_to_configured_steady_state_range_concurrency() {
    // One file with many ranges isolates the per-file limit. An omitted
    // override inherits the existing fanout, including non-default values.
    // The last two cases verify per-file multiplication and the global cap.
    for (fanout, files, budget, expected_startup, expected_steady) in [
        (None, 1, 64, 5, 5),
        (Some(0), 1, 64, 5, 1),
        (Some(1), 1, 64, 5, 1),
        (Some(3), 1, 64, 5, 3),
        (Some(4), 1, 64, 5, 4),
        (Some(7), 1, 64, 5, 7),
        (Some(3), 2, 64, 10, 6),
        (Some(7), 2, 3, 3, 3),
    ] {
        assert_coordinator_download_concurrency(
            crate::StorageConfig {
                download_concurrency: files as usize,
                download_concurrency_steady_state: files as usize,
                download_range_size_bytes: std::num::NonZeroU64::new(4096).unwrap(),
                download_intra_file_fanout: 5,
                download_intra_file_fanout_steady_state: fanout,
                download_global_range_concurrency: budget,
                ..Default::default()
            },
            files,
            expected_startup,
            expected_steady,
        )
        .await;
    }
}

/// Steady-state download over the object-store transport, which is the path
/// that actually opens the staging file with `O_DIRECT`. The `file://` tests
/// above stay buffered by design, so this is the only end-to-end exercise of
/// the aligned write path: multi-range tiling, the per-range accumulator, the
/// padded sub-block tail, the `set_len` trim back to the true size, and the
/// `O_DIRECT` verify read.
///
/// The payload size is deliberately not a block multiple so the final range is
/// a sub-block tail. If the filesystem rejects `O_DIRECT` the open falls back
/// to buffered and this still asserts the same correctness properties, so the
/// test is portable across CI filesystems.
#[tokio::test]
async fn test_steady_state_object_store_download_is_byte_exact() {
    use crate::keyspace_store::{DownloadMode, DownloadOptions};

    let temp = TempDir::new().unwrap();
    let (mut store, obj_store) = create_object_store_test(&temp);

    // 64 KiB ranges over a 200_000-byte payload: 3 full ranges plus a
    // 3392-byte tail that is neither range- nor block-aligned.
    const RANGE: u64 = 64 * 1024;
    const TOTAL: usize = 200_000;
    store.set_options(DownloadOptions {
        startup_file_concurrency: 4,
        steady_state_file_concurrency: 2,
        range_size_bytes: std::num::NonZeroU64::new(RANGE).unwrap(),
        intra_file_fanout: 4,
        steady_state_intra_file_fanout: None,
    });

    let payload: Vec<u8> = (0..TOTAL)
        .map(|i| (i.wrapping_mul(251) ^ 19) as u8)
        .collect();
    let fi = put_object(&obj_store, "path/steady.sst", &payload).await;

    let downloaded = store
        .ensure_files_with_mode(&[&fi], DownloadMode::SteadyState)
        .await
        .expect("steady-state O_DIRECT download must succeed");
    assert_eq!(downloaded, 1);
    assert!(store.contains(&fi), "file must land in the store");

    // Byte-exact, and trimmed back to the true length — a missing `set_len`
    // would leave the alignment padding behind as extra trailing zeros.
    let got = std::fs::read(store.file_path(&fi)).unwrap();
    assert_eq!(
        got.len(),
        TOTAL,
        "stored file must be trimmed to its true size, not the aligned size"
    );
    assert_eq!(got, payload, "steady-state download must be byte-exact");

    // No staging residue left behind by the padded/truncated write.
    let staging_leftovers: Vec<_> = std::fs::read_dir(store.staging_dir())
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.file_name())
        .collect();
    assert!(
        staging_leftovers.is_empty(),
        "staging must be empty after insert, found {staging_leftovers:?}"
    );
}

/// An empty (zero-byte) file fetches as a single empty range and verifies
/// as the SHA-256 of the empty string.
#[tokio::test]
async fn test_empty_file_fetches_and_verifies() {
    let temp = TempDir::new().unwrap();
    let obj_store = Arc::new(InMemory::new());

    let obj_path = "data/empty.sst";
    obj_store
        .put(
            &ObjPath::from(obj_path),
            PutPayload::from_bytes(bytes::Bytes::new()),
        )
        .await
        .unwrap();

    let mut store = create_test_store(&temp);
    store.set_object_store(obj_store);

    let url = format!("s3://bucket/{}", obj_path);
    let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(b""));
    let fi = FileInfo::with_digest(&url, checksum, 0).unwrap();

    let downloaded = store.ensure_files(&[&fi], 1).await.unwrap();
    assert_eq!(downloaded, 1);
    let on_disk = fs::read(store.file_path(&fi)).unwrap();
    assert!(on_disk.is_empty());
}

// ========================================================================
// Fetch Progress Gauge Tests
// ========================================================================

/// Collect the `keyspace.update.files_*` / `keyspace.update.bytes_*` gauges
/// from a debugging-recorder snapshot, keyed by metric name. Asserts every
/// progress gauge carries the harness's `keyspace="test"` label.
fn fetch_progress_gauges(
    snapshotter: &metrics_util::debugging::Snapshotter,
) -> std::collections::HashMap<String, f64> {
    use metrics_util::debugging::DebugValue;
    let mut out = std::collections::HashMap::new();
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        let name = key.key().name().to_string();
        if !name.starts_with("keyspace.update.files_")
            && !name.starts_with("keyspace.update.bytes_")
        {
            continue;
        }
        let keyspace = key
            .key()
            .labels()
            .find(|l| l.key() == "keyspace")
            .map(|l| l.value().to_string());
        assert_eq!(
            keyspace.as_deref(),
            Some("test"),
            "progress gauges must carry the keyspace label ({name})"
        );
        if let DebugValue::Gauge(v) = value {
            out.insert(name, v.0);
        }
    }
    out
}

/// A full fetch cycle stamps `*_expected` with the cycle totals and drives
/// `*_done` up to match; a follow-up cycle with nothing to fetch re-stamps
/// all four gauges to zero so stale progress never lingers.
#[test]
fn fetch_progress_gauges_track_cycle_and_reset_on_noop() {
    use metrics_util::debugging::DebuggingRecorder;

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let source_dir = TempDir::new().unwrap();
                let temp = TempDir::new().unwrap();
                let files = create_test_files(source_dir.path(), 3);
                let file_refs: Vec<_> = files.iter().collect();
                let total_bytes: f64 = files.iter().map(|f| f.size_bytes as f64).sum();
                let store = create_test_store(&temp);

                let downloaded = store
                    .ensure_files_with_mode(&file_refs, DownloadMode::Startup)
                    .await
                    .unwrap();
                assert_eq!(downloaded, 3);

                let g = fetch_progress_gauges(&snapshotter);
                assert_eq!(g["keyspace.update.files_expected"], 3.0);
                assert_eq!(g["keyspace.update.files_done"], 3.0);
                assert_eq!(g["keyspace.update.bytes_expected"], total_bytes);
                assert_eq!(g["keyspace.update.bytes_done"], total_bytes);

                // Second cycle: everything already in store — a no-op cycle
                // stamps 0/0 rather than leaving the previous cycle's values.
                let second = store
                    .ensure_files_with_mode(&file_refs, DownloadMode::Startup)
                    .await
                    .unwrap();
                assert_eq!(second, 0);

                let g = fetch_progress_gauges(&snapshotter);
                assert_eq!(g["keyspace.update.files_expected"], 0.0);
                assert_eq!(g["keyspace.update.files_done"], 0.0);
                assert_eq!(g["keyspace.update.bytes_expected"], 0.0);
                assert_eq!(g["keyspace.update.bytes_done"], 0.0);
            });
    });
}

/// When a cycle fails partway, `*_done` stops short of `*_expected` and the
/// shortfall stays visible — this gap (holding flat) is the stall/failure
/// signal the gauges exist to expose.
#[test]
fn fetch_progress_gauges_show_shortfall_on_failure() {
    use metrics_util::debugging::DebuggingRecorder;

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let source_dir = TempDir::new().unwrap();
                let temp = TempDir::new().unwrap();
                let good = create_test_files(source_dir.path(), 1).remove(0);
                // Unsupported scheme fails immediately and is non-retryable,
                // so the cycle errors while the good file still completes.
                let bad = FileInfo::with_digest(
                    "badscheme:///missing.sst",
                    Sha256Digest::from_hash(sha2::Sha256::digest(b"missing")),
                    999,
                )
                .unwrap();
                let store = create_test_store(&temp);

                let result = store
                    .ensure_files_with_mode(&[&good, &bad], DownloadMode::Startup)
                    .await;
                assert!(result.is_err(), "cycle with a bad file must fail");

                let g = fetch_progress_gauges(&snapshotter);
                assert_eq!(g["keyspace.update.files_expected"], 2.0);
                assert_eq!(g["keyspace.update.files_done"], 1.0);
                assert_eq!(
                    g["keyspace.update.bytes_expected"],
                    good.size_bytes as f64 + 999.0
                );
                assert_eq!(g["keyspace.update.bytes_done"], good.size_bytes as f64);
            });
    });
}

// ========================================================================
// Global range budget across downloaders
// ========================================================================

pub(crate) use concurrency_probe_store::ConcurrencyProbeStore;

/// A wrapper around an `InMemory` object store that records the maximum
/// number of `get_opts` range calls in flight at once. Calls park on an
/// optional test-controlled gate or briefly sleep so overlapping calls are
/// observed even when the inner store responds instantly.
mod concurrency_probe_store {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use async_trait::async_trait;
    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
    };

    pub(crate) struct ConcurrencyProbeStore {
        inner: Arc<InMemory>,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
        get_gate: Option<Arc<tokio::sync::Semaphore>>,
    }

    impl ConcurrencyProbeStore {
        pub(super) fn new(inner: Arc<InMemory>) -> Self {
            Self {
                inner,
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
                get_gate: None,
            }
        }

        pub(crate) fn with_get_gate(
            inner: Arc<InMemory>,
            gate: Arc<tokio::sync::Semaphore>,
        ) -> Self {
            Self {
                get_gate: Some(gate),
                ..Self::new(inner)
            }
        }

        pub(super) fn reset_max_in_flight(&self) {
            assert_eq!(self.in_flight.load(Ordering::SeqCst), 0);
            self.max_in_flight.store(0, Ordering::SeqCst);
        }

        pub(super) fn max_in_flight(&self) -> usize {
            self.max_in_flight.load(Ordering::SeqCst)
        }
    }

    impl std::fmt::Debug for ConcurrencyProbeStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("ConcurrencyProbeStore")
                .field("max_in_flight", &self.max_in_flight())
                .finish()
        }
    }

    impl std::fmt::Display for ConcurrencyProbeStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ConcurrencyProbeStore({:?})", self.inner)
        }
    }

    #[async_trait]
    impl ObjectStore for ConcurrencyProbeStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
            if options.range.is_none() || options.head {
                return self.inner.get_opts(location, options).await;
            }

            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(now, Ordering::SeqCst);
            if let Some(gate) = &self.get_gate {
                gate.acquire().await.unwrap().forget();
            } else {
                // Park inside the probe window so concurrent callers overlap
                // here instead of racing through an instant in-memory response.
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            self.in_flight.fetch_sub(1, Ordering::SeqCst);

            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, Result<Path>>,
        ) -> BoxStream<'static, Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }
}

/// Two downloaders sharing one range budget never exceed it in aggregate,
/// no matter what their per-keyspace `file_concurrency × intra_file_fanout`
/// would allow — the multiplication of per-keyspace ceilings is exactly the
/// production failure this budget exists to prevent.
#[tokio::test]
async fn test_shared_range_budget_bounds_aggregate_in_flight_ranges() {
    use std::num::NonZeroU64;

    let inner = Arc::new(InMemory::new());
    let probe = Arc::new(concurrency_probe_store::ConcurrencyProbeStore::new(
        inner.clone(),
    ));

    // 4 KiB files split into 1 KiB ranges → 4 ranges per file. Two
    // keyspaces × 2 files × 4 ranges = 16 ranges wanting to fly; the
    // per-keyspace knobs alone would admit 4 × 4 = 8 per keyspace.
    let range_size = NonZeroU64::new(1024).unwrap();
    let options = crate::keyspace_store::DownloadOptions {
        startup_file_concurrency: 4,
        steady_state_file_concurrency: 4,
        range_size_bytes: range_size,
        intra_file_fanout: 4,
        steady_state_intra_file_fanout: None,
    };
    let budget = Arc::new(tokio::sync::Semaphore::new(2));

    let temp_a = TempDir::new().unwrap();
    let temp_b = TempDir::new().unwrap();
    let mut harness_a = create_test_store(&temp_a);
    let mut harness_b = create_test_store(&temp_b);
    for harness in [&mut harness_a, &mut harness_b] {
        harness.set_object_store(probe.clone());
        harness.set_options(options);
        harness.set_range_budget(budget.clone());
    }

    let mut files = Vec::new();
    for i in 0..4 {
        let content: Vec<u8> = (0..4096u64).map(|b| (b ^ i) as u8).collect();
        files.push(put_object(&inner, &format!("data/budget-{i}.sst"), &content).await);
    }
    let (files_a, files_b) = files.split_at(2);

    let refs_a: Vec<&FileInfo> = files_a.iter().collect();
    let refs_b: Vec<&FileInfo> = files_b.iter().collect();
    let (res_a, res_b) = tokio::join!(
        harness_a.ensure_files_with_mode(&refs_a, DownloadMode::Startup),
        harness_b.ensure_files_with_mode(&refs_b, DownloadMode::Startup),
    );
    assert_eq!(res_a.unwrap(), 2);
    assert_eq!(res_b.unwrap(), 2);

    for file in files_a {
        assert!(harness_a.contains(file));
    }
    for file in files_b {
        assert!(harness_b.contains(file));
    }

    let max = probe.max_in_flight();
    assert!(max >= 2, "budget should be reachable, saw max {max}");
    assert!(
        max <= 2,
        "aggregate in-flight ranges exceeded the shared budget: {max} > 2"
    );
}

/// The verify budget gates the verification stage across downloaders: while
/// its permits are held, fetched files sit staged and unverified — no insert
/// completes — and releasing the budget lets every waiting download finish.
/// This is the cross-keyspace CPU bound; downloads (fetch) are not gated by
/// it.
#[tokio::test]
async fn test_shared_verify_budget_gates_verification_stage() {
    let inner = Arc::new(InMemory::new());
    let verify_budget = Arc::new(tokio::sync::Semaphore::new(1));

    let temp_a = TempDir::new().unwrap();
    let temp_b = TempDir::new().unwrap();
    let mut harness_a = create_test_store(&temp_a);
    let mut harness_b = create_test_store(&temp_b);
    for harness in [&mut harness_a, &mut harness_b] {
        harness.set_object_store(inner.clone());
        harness.set_verify_budget(verify_budget.clone());
    }

    let content: Vec<u8> = (0..8192u64).map(|b| (b % 251) as u8).collect();
    let file_a = put_object(&inner, "data/verify-gate-a.sst", &content).await;
    let file_b = put_object(&inner, "data/verify-gate-b.sst", &content[..4096]).await;

    // Hold the only permit: fetches proceed, but neither keyspace's file
    // can enter verification, so neither download completes.
    let held = verify_budget.clone().acquire_owned().await.unwrap();
    let refs_a = [&file_a];
    let refs_b = [&file_b];
    let download_a = harness_a.ensure_files_with_mode(&refs_a, DownloadMode::Startup);
    let download_b = harness_b.ensure_files_with_mode(&refs_b, DownloadMode::Startup);
    tokio::pin!(download_a);
    tokio::pin!(download_b);

    let blocked = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        futures::future::join(&mut download_a, &mut download_b),
    )
    .await;
    assert!(
        blocked.is_err(),
        "downloads must not complete while the verify budget is held"
    );
    assert!(!harness_a.contains(&file_a));
    assert!(!harness_b.contains(&file_b));

    // Releasing the budget unblocks both, one hash at a time.
    drop(held);
    let (res_a, res_b) = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        futures::future::join(download_a, download_b),
    )
    .await
    .expect("downloads complete once the verify budget is released");
    assert_eq!(res_a.unwrap(), 1);
    assert_eq!(res_b.unwrap(), 1);
    assert!(harness_a.contains(&file_a));
    assert!(harness_b.contains(&file_b));
}

/// A file waiting to be verified must not hold its fetch permit: with room for
/// one fetch at a time, the next file still starts downloading.
#[tokio::test]
async fn test_file_waiting_for_verification_does_not_block_the_next_fetch() {
    let temp = TempDir::new().unwrap();
    let (mut harness, inner) = create_object_store_test(&temp);
    let verify_budget = Arc::new(tokio::sync::Semaphore::new(0));
    harness.set_verify_budget(verify_budget.clone());
    let first = put_object(&inner, "data/first.sst", b"the larger file goes first").await;
    let second = put_object(&inner, "data/second.sst", b"the smaller one").await;

    let files = [&first, &second];
    let download = harness.ensure_files(&files, 1);
    tokio::pin!(download);
    let both_staged = async {
        while !files
            .iter()
            .all(|file| harness.staging_dir().join(file.store_filename()).exists())
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        result = &mut download => panic!("finished without verifying: {result:?}"),
        staged = tokio::time::timeout(std::time::Duration::from_secs(10), both_staged) => {
            staged.expect("the second fetch must start while the first file waits");
        }
    }

    verify_budget.add_permits(1);
    let downloaded = tokio::time::timeout(std::time::Duration::from_secs(10), download)
        .await
        .expect("both files must finish once verification can run");
    assert_eq!(downloaded.unwrap(), 2);
    assert!(files.iter().all(|file| harness.contains(file)));
}
