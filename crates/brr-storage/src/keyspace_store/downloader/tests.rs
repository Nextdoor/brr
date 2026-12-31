//! Tests for the download pipeline: fetch (file/s3), verify, ensure_files,
//! and the per-range delivery invariants.

use std::fs;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use object_store::path::Path as ObjPath;
use object_store::{GetOptions, ObjectStore, ObjectStoreExt};
use sha2::Digest;
use tempfile::TempDir;
use url::Url;

use ::metrics::Counter;

use super::super::verification::{verify_digest, VerificationError};
use super::fetch::RangeFetch;
use super::*;

fn make_file_info_with_url(url: &str, content: &[u8]) -> FileInfo {
    let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(content));
    FileInfo::with_digest(url, checksum, content.len() as u64).unwrap()
}

/// Create a (store, downloader) pair for tests.
fn create_test_store(temp: &TempDir) -> ContentStore {
    ContentStore::new(temp.path().join("store"), temp.path().join("staging"))
}

#[tokio::test]
async fn test_download_local_file() {
    let source_dir = TempDir::new().unwrap();
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    let downloader = Downloader::new();

    // Create source file
    let source_file = source_dir.path().join("test.txt");
    let content = b"test content";
    let mut file = fs::File::create(&source_file).unwrap();
    file.write_all(content).unwrap();
    drop(file);

    // Download using file:// URL
    let url = format!("file://{}", source_file.display());
    let file_info = make_file_info_with_url(&url, content);
    let (dest_path, digest) = downloader.download(&store, &file_info).await.unwrap();

    // Verify downloaded file
    assert!(dest_path.exists());
    let downloaded = fs::read_to_string(&dest_path).unwrap();
    assert_eq!(downloaded, "test content");

    // Verify inline hash matches expected
    assert_eq!(digest, file_info.checksum);
}

#[tokio::test]
async fn test_download_nonexistent_local_file() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    let downloader = Downloader::new();

    let file_info = make_file_info_with_url("file:///nonexistent/file.txt", b"dummy");
    let result = downloader.download(&store, &file_info).await;

    assert!(result.is_err());
    assert!(matches!(
        result.unwrap_err(),
        DownloadError::FileError { .. }
    ));
}

#[tokio::test]
async fn test_download_unsupported_scheme() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    let downloader = Downloader::new();

    let file_info = make_file_info_with_url("http://example.com/file.txt", b"dummy");
    let result = downloader.download(&store, &file_info).await;

    assert!(result.is_err());
    assert!(matches!(
        result.unwrap_err(),
        DownloadError::UnsupportedScheme(_)
    ));
}

#[tokio::test]
async fn test_download_creates_staging_dir() {
    let source_dir = TempDir::new().unwrap();
    let temp = TempDir::new().unwrap();
    // Use nested staging dir to verify it gets created
    let store = ContentStore::new(
        temp.path().join("store"),
        temp.path().join("nested/staging"),
    );
    let downloader = Downloader::new();

    // Staging dir doesn't exist yet
    assert!(!store.staging_dir().exists());

    let source_file = source_dir.path().join("test.txt");
    let content = b"test";
    fs::write(&source_file, content).unwrap();

    let url = format!("file://{}", source_file.display());
    let file_info = make_file_info_with_url(&url, content);
    let (_path, _digest) = downloader.download(&store, &file_info).await.unwrap();

    // Staging dir should now exist
    assert!(store.staging_dir().exists());
}

// ========================================================================
// Concurrency tests
// ========================================================================

/// High concurrency downloads many distinct files correctly.
///
/// Verifies that buffer_unordered with concurrency > file count works and
/// all files land in the store with correct content.
#[tokio::test]
async fn test_ensure_files_high_concurrency() {
    let source_dir = TempDir::new().unwrap();
    let temp = TempDir::new().unwrap();

    let file_count = 50;
    let mut file_infos = Vec::with_capacity(file_count);
    for i in 0..file_count {
        let content = format!("distinct content for file {}", i);
        let path = source_dir.path().join(format!("file_{}.sst", i));
        fs::write(&path, content.as_bytes()).unwrap();
        let url = format!("file://{}", path.display());
        file_infos.push(make_file_info_with_url(&url, content.as_bytes()));
    }

    let store = create_test_store(&temp);
    let downloader = Downloader::new();
    let file_refs: Vec<_> = file_infos.iter().collect();

    let downloaded = downloader
        .ensure_files_with_concurrency(&store, &file_refs, 32)
        .await
        .unwrap();

    assert_eq!(downloaded, file_count, "all files should be downloaded");
    for fi in &file_infos {
        assert!(
            store.contains(fi),
            "store missing file {}",
            fi.checksum_hex()
        );
    }

    // Running again should download nothing (all already in store)
    let second_run = downloader
        .ensure_files_with_concurrency(&store, &file_refs, 32)
        .await
        .unwrap();
    assert_eq!(second_run, 0, "second run should skip all cached files");
}

/// Two FileInfo entries with identical content share the same checksum and
/// therefore the same staging path. ensure_files must handle this without
/// errors — the second insert sees the store already populated.
#[tokio::test]
async fn test_ensure_files_shared_checksum() {
    let source_dir = TempDir::new().unwrap();
    let temp = TempDir::new().unwrap();

    // Two physically distinct source files with identical content.
    let content = b"identical content shared by both files";
    let path1 = source_dir.path().join("copy1.sst");
    let path2 = source_dir.path().join("copy2.sst");
    fs::write(&path1, content).unwrap();
    fs::write(&path2, content).unwrap();

    let url1 = format!("file://{}", path1.display());
    let url2 = format!("file://{}", path2.display());
    let fi1 = make_file_info_with_url(&url1, content);
    let fi2 = make_file_info_with_url(&url2, content);

    // Same checksum → same store path → same staging path
    assert_eq!(fi1.checksum_hex(), fi2.checksum_hex());
    assert_eq!(fi1.store_filename(), fi2.store_filename());

    let store = create_test_store(&temp);
    let downloader = Downloader::new();

    // Should complete without error even though both futures race on the
    // same staging file and the same store destination.
    let result = downloader
        .ensure_files_with_concurrency(&store, &[&fi1, &fi2], 4)
        .await;
    assert!(
        result.is_ok(),
        "ensure_files should not error on shared checksum: {:?}",
        result
    );

    // Both FileInfo resolve to the same store entry; it must exist.
    assert!(store.contains(&fi1));
    assert!(store.contains(&fi2));
}

#[test]
fn test_is_retryable_classification() {
    use std::io;

    // IO errors are retryable (transient disk/network issues).
    assert!(DownloadError::Io(io::Error::other("disk")).is_retryable());

    // File errors are retryable (source file may appear later).
    assert!(DownloadError::FileError {
        path: "/tmp/x".to_string(),
        source: io::Error::new(io::ErrorKind::NotFound, "gone"),
    }
    .is_retryable());

    // Object store errors are retryable (S3 transient failures).
    assert!(DownloadError::ObjectStoreError {
        url: "s3://bucket/key".to_string(),
        error: "timeout".to_string(),
    }
    .is_retryable());

    // Verification errors are retryable (transport corruption).
    assert!(
        DownloadError::Verification(VerificationError::ChecksumMismatch {
            expected: Sha256Digest::from_hash(sha2::Sha256::digest(b"a")),
            actual: Sha256Digest::from_hash(sha2::Sha256::digest(b"b")),
        })
        .is_retryable()
    );

    // UnsupportedScheme is NOT retryable (permanent).
    assert!(!DownloadError::UnsupportedScheme("ftp".to_string()).is_retryable());

    // InvalidUrl is NOT retryable (permanent).
    assert!(!DownloadError::InvalidUrl("not-a-url".to_string()).is_retryable());
}

#[tokio::test]
async fn test_download_s3_via_in_memory_store() {
    use object_store::memory::InMemory;
    use object_store::PutPayload;

    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    let mut downloader = Downloader::new();

    // Set up in-memory object store with a test file.
    // s3://bucket/path/test.sst → url.path() = "/path/test.sst"
    let obj_store = Arc::new(InMemory::new());
    let content = b"s3 object content for testing";
    obj_store
        .put(
            &ObjPath::from("/path/test.sst"),
            PutPayload::from_bytes(bytes::Bytes::from_static(content)),
        )
        .await
        .unwrap();
    downloader.set_object_store(obj_store);

    // Download via S3 URL path.
    let file_info = make_file_info_with_url("s3://bucket/path/test.sst", content);
    let (dest_path, digest) = downloader.download(&store, &file_info).await.unwrap();

    // Verify file was downloaded correctly.
    let downloaded = fs::read(&dest_path).unwrap();
    assert_eq!(downloaded, content);

    // Verify inline SHA256 matches.
    assert_eq!(digest, file_info.checksum);
}

#[tokio::test]
async fn test_download_s3_checksum_mismatch() {
    use object_store::memory::InMemory;
    use object_store::PutPayload;

    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    let mut downloader = Downloader::new();

    let obj_store = Arc::new(InMemory::new());
    // Same length as the declared content below so the per-range length
    // invariant passes; only the bytes (and therefore the hash) differ.
    let actual_content = b"actual_content!!!";
    obj_store
        .put(
            &ObjPath::from("/path/test.sst"),
            PutPayload::from_bytes(bytes::Bytes::from_static(actual_content)),
        )
        .await
        .unwrap();
    downloader.set_object_store(obj_store);

    // Create file_info with wrong checksum (based on different content of the
    // same length).
    let declared_content = b"different content";
    assert_eq!(actual_content.len(), declared_content.len());
    let file_info = make_file_info_with_url("s3://bucket/path/test.sst", declared_content);
    let (_, digest) = downloader.download(&store, &file_info).await.unwrap();

    // The download itself succeeds, but the digest won't match the expected one.
    assert_ne!(digest, file_info.checksum);

    // Verify that verify_digest catches the mismatch.
    assert!(verify_digest(&digest, &file_info.checksum).is_err());
}

// ========================================================================
// Range-delivery invariant tests
//
// object_store's resume-after-error path re-validates only the ETag of the
// resumed response, not that it is a 206 with the matching Content-Range.
// A malformed resume can therefore deliver too few bytes (truncated) or a
// full-object 200 (too many) for a bounded range. The fetch path must catch
// this per-range (so only that range is refetched) rather than letting the
// corruption land on disk and surface much later as a whole-file hash miss.
// ========================================================================

/// A mock ObjectStore whose `get_opts` ignores the requested range and
/// instead replays a fixed sequence of byte chunks per call. Used to inject
/// over-/under-length range deliveries. Each call pops the next script entry,
/// so a test can model "bad delivery, then good delivery on retry".
#[derive(Debug)]
struct ScriptedRangeStore {
    /// One entry per `get_opts` call: the chunks that call should stream.
    scripts: std::sync::Mutex<std::collections::VecDeque<Vec<bytes::Bytes>>>,
    /// Break the connection after the last chunk of this many first calls.
    broken_gets: usize,
    /// When each `get_opts` call came in.
    gets: std::sync::Mutex<Vec<tokio::time::Instant>>,
    /// The range length the mock claims in `GetResult::range`.
    claimed_len: u64,
}

impl ScriptedRangeStore {
    fn new(claimed_len: u64, scripts: Vec<Vec<bytes::Bytes>>) -> Self {
        Self {
            scripts: std::sync::Mutex::new(scripts.into()),
            broken_gets: 0,
            gets: std::sync::Mutex::new(Vec::new()),
            claimed_len,
        }
    }
}

impl std::fmt::Display for ScriptedRangeStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ScriptedRangeStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for ScriptedRangeStore {
    async fn get_opts(
        &self,
        location: &ObjPath,
        _options: GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let earlier_gets = {
            let mut gets = self.gets.lock().unwrap();
            gets.push(tokio::time::Instant::now());
            gets.len() - 1
        };
        // Pop the next scripted delivery, but keep the final one so it repeats
        // for every retry — a single-entry script models a persistently bad
        // response, while a two-entry script models "bad, then good on retry".
        let chunks = {
            let mut scripts = self.scripts.lock().unwrap();
            if scripts.len() > 1 {
                scripts.pop_front().unwrap()
            } else {
                scripts
                    .front()
                    .cloned()
                    .expect("get_opts called with no scripted deliveries")
            }
        };
        let broken = (earlier_gets < self.broken_gets).then(|| {
            Err(object_store::Error::Generic {
                store: "scripted",
                source: "connection reset".into(),
            })
        });
        let stream = futures::stream::iter(chunks.into_iter().map(Ok).chain(broken)).boxed();
        Ok(object_store::GetResult {
            payload: object_store::GetResultPayload::Stream(stream),
            meta: object_store::ObjectMeta {
                location: location.clone(),
                last_modified: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
                size: self.claimed_len,
                e_tag: None,
                version: None,
            },
            range: 0..self.claimed_len,
            attributes: object_store::Attributes::default(),
        })
    }

    async fn put_opts(
        &self,
        _: &ObjPath,
        _: object_store::PutPayload,
        _: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        unimplemented!("ScriptedRangeStore only supports get_opts")
    }

    async fn put_multipart_opts(
        &self,
        _: &ObjPath,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        unimplemented!("ScriptedRangeStore only supports get_opts")
    }

    fn delete_stream(
        &self,
        _: futures::stream::BoxStream<'static, object_store::Result<ObjPath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjPath>> {
        unimplemented!("ScriptedRangeStore only supports get_opts")
    }

    fn list(
        &self,
        _: Option<&ObjPath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        unimplemented!("ScriptedRangeStore only supports get_opts")
    }

    async fn list_with_delimiter(
        &self,
        _: Option<&ObjPath>,
    ) -> object_store::Result<object_store::ListResult> {
        unimplemented!("ScriptedRangeStore only supports get_opts")
    }

    async fn copy_opts(
        &self,
        _: &ObjPath,
        _: &ObjPath,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        unimplemented!("ScriptedRangeStore only supports get_opts")
    }
}

/// Open a fresh staging file pre-sized to `total_size`, mirroring the
/// real fetch path's up-front `set_len`.
fn open_staging(temp: &TempDir, total_size: u64) -> Arc<std::fs::File> {
    let path = temp.path().join("staging.sst");
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path)
        .unwrap();
    f.set_len(total_size).unwrap();
    Arc::new(f)
}

/// Ample static range budget for single-range tests — the budget's
/// contention behavior is covered by the shared-budget tests in
/// `tests/content_store.rs`.
static TEST_RANGE_BUDGET: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(64);

/// Build a single-range [`RangeFetch`] against `store` for a test.
fn test_range_fetch<'a>(
    store: &'a dyn ObjectStore,
    url: &'a Url,
    path: &'a ObjPath,
    staging: Arc<std::fs::File>,
) -> RangeFetch<'a> {
    RangeFetch {
        store,
        path,
        url,
        staging_file: staging,
        range_budget: &TEST_RANGE_BUDGET,
        fetch_bytes: Counter::noop(),
        range_retries: Counter::noop(),
        n_ranges: 1,
        direct_io: false,
    }
}

/// Issue a single `stream_attempt` for `range` against `store`, bypassing the
/// retry/backoff loop so the invariant is tested in isolation (and fast).
async fn single_stream_attempt(
    store: &dyn ObjectStore,
    range: std::ops::Range<u64>,
    staging: &Arc<std::fs::File>,
) -> Result<(), DownloadError> {
    let url = Url::parse("s3://bucket/path/test.sst").unwrap();
    let path = ObjPath::from("/path/test.sst");
    test_range_fetch(store, &url, &path, staging.clone())
        .stream_attempt(range.start, range.end - range.start)
        .await
}

#[tokio::test]
async fn test_range_too_few_bytes_is_retryable() {
    // Range is [0, 16) but the stream delivers only 10 bytes.
    let temp = TempDir::new().unwrap();
    let staging = open_staging(&temp, 16);
    let store = ScriptedRangeStore::new(16, vec![vec![bytes::Bytes::from_static(b"0123456789")]]);

    let err = single_stream_attempt(&store, 0..16, &staging)
        .await
        .expect_err("short range delivery must error");

    assert!(
        matches!(
            err,
            DownloadError::IncompleteRange {
                expected: 16,
                actual: 10,
                ..
            }
        ),
        "expected IncompleteRange{{expected:16, actual:10}}, got {err:?}"
    );
    assert!(
        err.is_retryable(),
        "incomplete-range error must be retryable"
    );
}

#[tokio::test]
async fn test_range_too_many_bytes_is_refused_before_writing() {
    use std::os::unix::fs::FileExt;

    use super::directio::DIO_BLOCK;

    // Like a full-object response: each chunk fits in the range, but together
    // they run past it. Whole blocks, so that a writer that accepted the second
    // one would reach the file in direct mode too.
    let len = DIO_BLOCK as u64;
    let range = len..2 * len;
    let untouched = vec![0xEE; 4 * DIO_BLOCK];

    for direct_io in [false, true] {
        let temp = TempDir::new().unwrap();
        let staging = open_staging(&temp, untouched.len() as u64);
        staging.write_all_at(&untouched, 0).unwrap();
        let chunk = bytes::Bytes::from(vec![0x11; DIO_BLOCK]);
        let store = ScriptedRangeStore::new(len, vec![vec![chunk.clone(), chunk]]);

        let url = Url::parse("s3://bucket/path/test.sst").unwrap();
        let path = ObjPath::from("/path/test.sst");
        let mut ctx = test_range_fetch(&store, &url, &path, staging.clone());
        ctx.direct_io = direct_io;
        let err = ctx
            .stream_attempt(range.start, len)
            .await
            .expect_err("over-long range delivery must error");

        assert!(
            matches!(
                err,
                DownloadError::IncompleteRange { expected, actual, .. }
                    if expected == len && actual == 2 * len
            ),
            "direct_io={direct_io}: {err:?}"
        );
        assert!(err.is_retryable());

        // Neighbouring ranges may already be on disk.
        let mut on_disk = vec![0; untouched.len()];
        staging.read_exact_at(&mut on_disk, 0).unwrap();
        for outside in [
            &on_disk[..range.start as usize],
            &on_disk[range.end as usize..],
        ] {
            assert!(
                outside.iter().all(|b| *b == 0xEE),
                "direct_io={direct_io}: wrote outside the requested range"
            );
        }
    }
}

#[tokio::test]
async fn test_range_retry_recovers_after_bad_delivery() {
    // First attempt delivers too few bytes; the second attempt (the per-range
    // retry) delivers the full range and the fetch succeeds. Asserts the
    // recovery is range-scoped: no whole-file re-download is needed.
    let temp = TempDir::new().unwrap();
    let staging = open_staging(&temp, 8);
    let full = b"ABCDEFGH";
    let store = ScriptedRangeStore::new(
        8,
        vec![
            vec![bytes::Bytes::from_static(b"ABCD")],  // short: 4 of 8
            vec![bytes::Bytes::copy_from_slice(full)], // full: 8 of 8
        ],
    );

    let url = Url::parse("s3://bucket/path/test.sst").unwrap();
    let path = ObjPath::from("/path/test.sst");
    test_range_fetch(&store, &url, &path, staging.clone())
        .fetch(0..8, 0)
        .await
        .expect("retry should recover after a short delivery");

    // The full correct bytes must be on disk after the retry.
    let mut written = vec![0u8; 8];
    use std::os::unix::fs::FileExt;
    staging.read_exact_at(&mut written, 0).unwrap();
    assert_eq!(&written, full, "staging file must hold the full range");
}

/// Run one file through the whole pipeline against `deliveries`, the last of
/// which repeats. Returns the result, the bytes published to the store if any,
/// and the time of each GET. One GET is one attempt: the file fits in one range, and
/// a delivery of the right length never triggers a range-level retry.
async fn ensure_scripted_file(
    content: &[u8],
    deliveries: &[&[u8]],
) -> (
    Result<usize, DownloadError>,
    Option<Vec<u8>>,
    Vec<tokio::time::Instant>,
) {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    let scripts = deliveries
        .iter()
        .map(|body| vec![bytes::Bytes::copy_from_slice(body)])
        .collect();
    let object_store = Arc::new(ScriptedRangeStore::new(content.len() as u64, scripts));
    let mut downloader = Downloader::new();
    downloader.set_object_store(object_store.clone());

    let file = make_file_info_with_url("s3://bucket/path/test.sst", content);
    let result = downloader
        .ensure_files_with_concurrency(&store, &[&file], 1)
        .await;
    let path = store.file_path(&file);
    let stored = path.exists().then(|| fs::read(path).unwrap());
    let gets = object_store.gets.lock().unwrap().clone();
    (result, stored, gets)
}

#[tokio::test(start_paused = true)]
async fn test_corrupt_download_is_fetched_again() {
    let (result, stored, gets) =
        ensure_scripted_file(b"good bytes", &[b"bad bytes!", b"good bytes"]).await;

    assert_eq!(result.unwrap(), 1);
    assert_eq!(stored.as_deref(), Some(&b"good bytes"[..]));
    assert_eq!(gets.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn test_persistent_corruption_gives_up_after_three_retries() {
    let (result, stored, gets) = ensure_scripted_file(b"good bytes", &[b"bad bytes!"]).await;

    assert!(matches!(result, Err(DownloadError::Verification(_))));
    assert_eq!(stored, None, "corrupt bytes must not be published");
    assert_eq!(gets.len(), 4, "one attempt and three retries");
}

#[tokio::test]
async fn test_empty_range_passes() {
    // total_size == 0 yields an empty range [0, 0); RangeFetch::fetch
    // short-circuits before streaming, so no IncompleteRange is raised.
    let temp = TempDir::new().unwrap();
    let staging = open_staging(&temp, 0);
    // No scripts: get_opts must never be called for an empty range.
    let store = ScriptedRangeStore::new(0, vec![]);

    let url = Url::parse("s3://bucket/path/test.sst").unwrap();
    let path = ObjPath::from("/path/test.sst");
    test_range_fetch(&store, &url, &path, staging)
        .fetch(0..0, 0)
        .await
        .expect("empty range must succeed without fetching");
}

#[test]
fn test_incomplete_range_is_retryable() {
    assert!(DownloadError::IncompleteRange {
        url: "s3://bucket/key".to_string(),
        expected: 16,
        actual: 10,
    }
    .is_retryable());
}

#[tokio::test]
async fn test_direct_io_reassembles_exact_bytes() {
    // The O_DIRECT write path must reassemble the exact range bytes even when
    // the body arrives as odd-sized chunks that straddle the flush-block
    // boundary and end on a non-block-aligned total. We write to a regular
    // file (O_DIRECT only changes caching, not write_all_at semantics), so the
    // test is independent of whether the temp FS supports O_DIRECT. The padding
    // the writer appends past `total` is what the real fetch path trims.
    let temp = TempDir::new().unwrap();
    let total: usize = 2 * 1024 * 1024 + 1234; // > 2 flush blocks, unaligned tail
    let staging = open_staging(&temp, total as u64);

    let payload: Vec<u8> = (0..total).map(|i| (i.wrapping_mul(31) ^ 7) as u8).collect();
    // Chunk boundaries deliberately not block-aligned, and one chunk spans a
    // full flush block plus change.
    let chunks = vec![
        bytes::Bytes::copy_from_slice(&payload[..700_000]),
        bytes::Bytes::copy_from_slice(&payload[700_000..1_900_000]),
        bytes::Bytes::copy_from_slice(&payload[1_900_000..]),
    ];
    let store = ScriptedRangeStore::new(total as u64, vec![chunks]);

    let url = Url::parse("s3://bucket/path/test.sst").unwrap();
    let path = ObjPath::from("/path/test.sst");
    let mut ctx = test_range_fetch(&store, &url, &path, staging.clone());
    ctx.direct_io = true;
    ctx.stream_attempt(0, total as u64)
        .await
        .expect("direct-io stream_attempt must succeed");

    let mut got = vec![0u8; total];
    use std::os::unix::fs::FileExt;
    staging.read_exact_at(&mut got, 0).unwrap();
    assert_eq!(got, payload, "direct-io writer must reassemble exact bytes");
}

/// Drive `stream_attempt` with direct-io over consecutive `range_size` ranges
/// tiling `payload`, mirroring fetch_object_store_to_staging's range layout.
/// Each range's body arrives as two uneven chunks to stress the accumulator.
async fn tile_direct_ranges(staging: &Arc<std::fs::File>, payload: &[u8], range_size: u64) {
    let total = payload.len() as u64;
    let url = Url::parse("s3://bucket/path/test.sst").unwrap();
    let path = ObjPath::from("/path/test.sst");
    let n_ranges = total.div_ceil(range_size);
    for i in 0..n_ranges {
        let start = i * range_size;
        let end = (start + range_size).min(total);
        let mid = start + (end - start) / 3;
        let chunks = vec![
            bytes::Bytes::copy_from_slice(&payload[start as usize..mid as usize]),
            bytes::Bytes::copy_from_slice(&payload[mid as usize..end as usize]),
        ];
        let store = ScriptedRangeStore::new(total, vec![chunks]);
        let mut ctx = test_range_fetch(&store, &url, &path, staging.clone());
        ctx.direct_io = true;
        ctx.stream_attempt(start, end - start)
            .await
            .expect("direct-io range stream_attempt must succeed");
    }
}

#[tokio::test]
async fn test_direct_io_multi_range_tiling() {
    // Drive the direct-io path across MULTIPLE concurrent-style ranges that tile
    // a file, mirroring fetch_object_store_to_staging. Exercises the cases the
    // single-range test can't: a non-final range whose write must end exactly on
    // its boundary (its finish() padding must be a no-op so it can't clobber the
    // next range), and a final range with a sub-block tail. We write to a plain
    // file (O_DIRECT only changes caching, not write_all_at semantics), so this
    // is independent of whether the temp FS supports O_DIRECT.
    use std::os::unix::fs::FileExt;

    let temp = TempDir::new().unwrap();
    let range_size: u64 = 256 * 1024; // a DIO_ALIGN multiple, as the real path enforces
    let total: usize = 2 * range_size as usize + 9000; // 3 ranges; last is a sub-block tail
    let staging = open_staging(&temp, total as u64);

    let payload: Vec<u8> = (0..total)
        .map(|i| (i.wrapping_mul(131) ^ 17) as u8)
        .collect();
    tile_direct_ranges(&staging, &payload, range_size).await;

    let mut got = vec![0u8; total];
    staging.read_exact_at(&mut got, 0).unwrap();
    assert_eq!(
        got, payload,
        "tiled direct-io ranges must reassemble the exact file"
    );
}

#[test]
fn test_range_size_rounds_up_only_when_direct() {
    use super::directio::{range_size, DIO_ALIGN};

    // Direct mode rounds a non-aligned configured size up to the next
    // DIO_ALIGN boundary so every range start stays aligned; buffered mode
    // uses the configured value verbatim.
    assert_eq!(range_size(250_000, true), 253_952); // 62 × 4096
    assert_eq!(range_size(250_000, false), 250_000);
    assert_eq!(range_size(1, true), DIO_ALIGN); // non-zero stays non-zero
                                                // An already-aligned size passes through unchanged in both modes.
    assert_eq!(range_size(DIO_ALIGN * 64, true), DIO_ALIGN * 64);
    assert_eq!(range_size(DIO_ALIGN * 64, false), DIO_ALIGN * 64);
}

#[tokio::test]
async fn test_direct_io_tiling_with_rounded_range_size() {
    // A non-aligned configured range size goes through range_size() rounding
    // (as fetch_object_store_to_staging does), yielding ranges that are
    // DIO_ALIGN-aligned but NOT DIO_BLOCK-aligned. A non-final range then ends
    // with a partial sub-block finish() write — aligned, no padding — that
    // must land exactly on the range boundary without clobbering the next
    // range. The block-aligned tiling test above can't hit that case: its
    // non-final finish() calls are no-ops.
    use std::os::unix::fs::FileExt;

    use super::directio::{DIO_ALIGN, DIO_BLOCK};

    let range_size = super::directio::range_size(250_000, true);
    assert!(range_size.is_multiple_of(DIO_ALIGN));
    assert!(
        !range_size.is_multiple_of(DIO_BLOCK as u64),
        "test needs a range size that is aligned but not block-aligned"
    );

    let temp = TempDir::new().unwrap();
    let total: usize = 2 * range_size as usize + 9000; // 3 ranges; last is an unaligned tail
    let staging = open_staging(&temp, total as u64);

    let payload: Vec<u8> = (0..total)
        .map(|i| (i.wrapping_mul(193) ^ 41) as u8)
        .collect();
    tile_direct_ranges(&staging, &payload, range_size).await;

    let mut got = vec![0u8; total];
    staging.read_exact_at(&mut got, 0).unwrap();
    assert_eq!(
        got, payload,
        "rounded-range-size direct-io tiling must reassemble the exact file"
    );
}

#[test]
fn test_verify_hash_direct_matches_sha256() {
    // The O_DIRECT verify read loop must hash exactly the file's bytes, incl.
    // the short final block at a non-DIO_BLOCK-aligned EOF. hash_direct works
    // on any readable file (O_DIRECT only changes caching, not read_at), so we
    // exercise it on a plain file — independent of whether the temp FS supports
    // O_DIRECT.
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("verify.sst");
    let total: usize = 2 * 256 * 1024 + 777; // > 2 blocks, non-block-aligned tail
    let payload: Vec<u8> = (0..total).map(|i| (i.wrapping_mul(97) ^ 5) as u8).collect();
    std::fs::write(&path, &payload).unwrap();

    let file = std::fs::File::open(&path).unwrap();
    let got = super::directio::hash_direct(&file, &Counter::noop()).unwrap();
    let expected = Sha256Digest::from_hash(sha2::Sha256::digest(&payload));
    assert_eq!(
        got, expected,
        "aligned verify read must match SHA-256 of bytes"
    );
}

#[test]
fn a_rate_is_in_decimal_megabytes_per_second() {
    let ms = std::time::Duration::from_millis;
    assert_eq!(mbps(3_000_000, ms(1500)), 2.0);
    assert_eq!(mbps(0, ms(1500)), 0.0);
    assert_eq!(mbps(3_000_000, ms(0)), 0.0);
}

#[test]
fn cycle_status_keeps_the_stages_apart() {
    let stats = CycleStats::default();
    stats.fetch_bytes.store(8_000_000, Ordering::Relaxed);
    stats.verify_bytes.store(6_000_000, Ordering::Relaxed);
    let metrics = DownloadMetrics::new();
    let _fetching = [metrics.enter_fetch(), metrics.enter_fetch()];
    let _verifying = metrics.enter_verify();
    assert_eq!(
        CycleStatus::new(Duration::from_secs(2), 4_000_000, &stats, &metrics),
        CycleStatus {
            fetch_in_flight: 2,
            fetch_mbps: 4.0,
            verify_in_flight: 1,
            verify_mbps: 3.0,
            aggregate_mbps: 2.0,
        }
    );
}

/// A file that fails verification was fetched, but not verified; one that
/// cannot be read was neither.
#[tokio::test]
async fn cycle_stats_count_each_stage_when_it_succeeds() {
    for (body, fetched, verified) in [(Some(b"body"), 4, 4), (Some(b"evil"), 4, 0), (None, 0, 0)] {
        let temp = TempDir::new().unwrap();
        let store = create_test_store(&temp);
        store.prepare_staging().unwrap();
        let source = temp.path().join("source.sst");
        if let Some(body) = body {
            fs::write(&source, body).unwrap();
        }
        let file = make_file_info_with_url(&format!("file://{}", source.display()), b"body");
        let stats = CycleStats::default();
        let result = Downloader::new()
            .download_verify_insert(
                &store,
                &file,
                Arc::new(Semaphore::new(1)),
                &stats,
                DownloadMode::Startup,
            )
            .await;
        assert_eq!(result.is_ok(), verified == 4, "{result:?}");
        assert_eq!(stats.fetch_bytes.load(Ordering::Relaxed), fetched);
        assert_eq!(stats.verify_bytes.load(Ordering::Relaxed), verified);
    }
}

/// The waits between GETs grow, in both retry loops.
#[tokio::test(start_paused = true)]
async fn test_retries_back_off() {
    let waits = |gets: &[tokio::time::Instant]| -> Vec<u128> {
        gets.windows(2)
            .map(|pair| (pair[1] - pair[0]).as_millis())
            .collect()
    };
    let (result, _, gets) = ensure_scripted_file(b"good bytes", &[b"bad bytes!"]).await;
    assert!(result.is_err());
    assert_eq!(waits(&gets), [500, 1000, 2000]);

    // A short delivery is retried within each file attempt first, at once and
    // then with waits of its own.
    let (result, _, gets) = ensure_scripted_file(b"good bytes", &[b"short"]).await;
    assert!(matches!(
        result,
        Err(DownloadError::IncompleteRange {
            expected: 10,
            actual: 5,
            ..
        })
    ));
    let range = [0, 250, 500, 1000, 2000];
    let expected = [&range[..], &[500], &range, &[1000], &range, &[2000], &range].concat();
    assert_eq!(waits(&gets), expected);
}

#[tokio::test]
async fn test_range_recovers_from_a_broken_stream_and_empty_chunks() {
    use std::os::unix::fs::FileExt;

    let temp = TempDir::new().unwrap();
    let staging = open_staging(&temp, 8);
    let [ab, empty, cdefgh] = [&b"AB"[..], b"", b"CDEFGH"].map(bytes::Bytes::from_static);
    let complete = vec![ab.clone(), empty, cdefgh];
    let breaks_after = |first: Vec<bytes::Bytes>| {
        let mut store = ScriptedRangeStore::new(8, vec![first, complete.clone()]);
        store.broken_gets = 1;
        store
    };

    let store = breaks_after(complete.clone());
    let err = single_stream_attempt(&store, 0..8, &staging)
        .await
        .expect_err("a broken stream is an error even after the last byte");
    let DownloadError::ObjectStoreError { url, error } = err else {
        panic!("{err:?}");
    };
    assert_eq!(url, "s3://bucket/path/test.sst");
    assert!(error.contains("connection reset"), "{error}");

    staging.write_all_at(&[0; 8], 0).unwrap();
    let store = breaks_after(vec![ab]);
    let url = Url::parse("s3://bucket/path/test.sst").unwrap();
    let path = ObjPath::from("/path/test.sst");
    test_range_fetch(&store, &url, &path, staging.clone())
        .fetch(0..8, 0)
        .await
        .expect("the range must be fetched again");
    assert_eq!(store.gets.lock().unwrap().len(), 2);
    let mut written = [0; 8];
    staging.read_exact_at(&mut written, 0).unwrap();
    assert_eq!(&written, b"ABCDEFGH");
}

/// The configured range size reaches the fetch path.
#[tokio::test]
async fn test_set_options_controls_the_ranges() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    let object_store = Arc::new(ScriptedRangeStore::new(
        4,
        vec![vec![bytes::Bytes::from_static(b"same")]],
    ));
    let mut downloader = Downloader::new();
    downloader.set_object_store(object_store.clone());
    downloader.set_options(DownloadOptions {
        range_size_bytes: std::num::NonZeroU64::new(4).unwrap(),
        ..DownloadOptions::default()
    });

    let file = make_file_info_with_url("s3://bucket/f.sst", b"samesamesame");
    let progress = KeyspaceFetchProgress::new("test");
    let downloaded = downloader
        .ensure_files(&store, &[&file], DownloadMode::Startup, &progress)
        .await
        .unwrap();
    assert_eq!(downloaded, 1);
    assert_eq!(object_store.gets.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn test_bad_object_path_is_reported_with_its_url() {
    // An empty path segment is a valid URL but not a valid object path.
    let url = "s3://bucket/a//b.sst";
    let file = make_file_info_with_url(url, b"dummy");
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    let own_client = Downloader::new();
    let mut shared_client = Downloader::new();
    shared_client.set_object_store(Arc::new(ScriptedRangeStore::new(0, vec![])));

    for downloader in [own_client, shared_client] {
        let err = downloader.download(&store, &file).await.unwrap_err();
        let DownloadError::ObjectStoreError {
            url: reported,
            error,
        } = err
        else {
            panic!("{err:?}");
        };
        assert_eq!(reported, url);
        assert!(error.contains("empty path segment"), "{error}");
    }
}

/// A closed budget fails the file and publishes nothing.
#[tokio::test]
async fn test_closed_budgets_are_errors() {
    let closed = Arc::new(Semaphore::new(1));
    closed.close();
    // The fetch permit is held while a range permit is taken.
    let open = Arc::new(Semaphore::new(2));

    for (budget, expected) in [
        ("fetch", "fetch semaphore closed"),
        ("range", "range budget semaphore closed"),
        ("verify", "verify budget semaphore closed"),
    ] {
        let pick = |name| Arc::clone(if budget == name { &closed } else { &open });
        let temp = TempDir::new().unwrap();
        let store = create_test_store(&temp);
        store.prepare_staging().unwrap();
        let body = bytes::Bytes::from_static(b"body");
        let mut downloader = Downloader::new();
        downloader.set_object_store(Arc::new(ScriptedRangeStore::new(4, vec![vec![body]])));
        downloader.set_range_budget(pick("range"));
        downloader.set_verify_budget(pick("verify"));

        let file = make_file_info_with_url("s3://bucket/f.sst", b"body");
        let err = downloader
            .download_verify_insert(
                &store,
                &file,
                pick("fetch"),
                &CycleStats::default(),
                DownloadMode::Startup,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&err, DownloadError::Io(e) if e.to_string().starts_with(expected)),
            "{budget}: {err:?}"
        );
        assert!(!store.contains(&file));
    }
}

/// The mismatch is reported, not the failed cleanup. `/proc/version` can be read but not deleted.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_an_undeletable_staging_file_is_still_a_mismatch() {
    let err = verify::verify_staging(
        std::path::Path::new("/proc/version"),
        &make_file_info_with_url("s3://bucket/f.sst", b"other"),
        &DownloadMetrics::new(),
        DownloadMode::Startup,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, DownloadError::Verification(_)), "{err:?}");
}

/// Startup fills the page cache on purpose; later downloads must not evict it.
#[test]
fn test_mode_properties() {
    let (startup, steady) = (DownloadMode::Startup, DownloadMode::SteadyState);
    assert_eq!(startup.label(), "startup");
    assert_eq!(steady.label(), "steady-state");
    assert!(!startup.wants_direct_io());
    assert_eq!(steady.wants_direct_io(), cfg!(target_os = "linux"));
}
