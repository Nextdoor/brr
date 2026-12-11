//! S3 integration tests using MinIO via testcontainers.
//!
//! These tests exercise the S3 code paths that are impossible to reach with `file://` URLs:
//! - `S3ManifestSource::fetch_all()` with etag caching
//! - `ContentStore::download_object_store()`
//! - `parse_s3_url()`
//! - `coordinator.start()` → `run_manifest_poller` → `run_execution_loop` with S3 manifests
//!
//! Rather than mutating global AWS env vars, each test injects a pre-built `ObjectStore`
//! via the DI setters on `S3ManifestSource`, `ContentStore`, and
//! `Coordinator`. This avoids process-global state and allows parallel execution.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use brr_testgen::{generate_test_data, TestDataConfig};
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use tempfile::TempDir;
use testcontainers::core::{ExecCommand, IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ContainerRequest, GenericImage, ImageExt};

use crate::config::StorageConfig;
use crate::coordinator::manifest_source::S3ManifestSource;
use crate::coordinator::Coordinator;
use crate::keyspace_store::content_store::ContentStore;
use crate::keyspace_store::downloader::Downloader;
use crate::keyspace_store::KeyspaceStore;
use crate::manifest::{FileInfo, KeyspaceManifest, SlotGroupSpec};
use crate::testutil::tokio_get;

// ============================================================================
// Helpers
// ============================================================================

/// Start a testcontainer with retries to handle transient Docker pull failures
/// ("bytes remaining on stream" errors).
async fn start_with_retry<I, F>(
    image_fn: F,
    max_retries: u32,
) -> std::result::Result<ContainerAsync<I>, testcontainers::TestcontainersError>
where
    I: testcontainers::Image,
    F: Fn() -> ContainerRequest<I>,
{
    let mut last_err = None;
    for attempt in 0..=max_retries {
        match image_fn().start().await {
            Ok(container) => return Ok(container),
            Err(e) => {
                if attempt < max_retries {
                    eprintln!(
                        "Container start attempt {}/{} failed: {e}, retrying...",
                        attempt + 1,
                        max_retries + 1,
                    );
                    tokio::time::sleep(Duration::from_secs(2u64.pow(attempt))).await;
                }
                last_err = Some(e);
            }
        }
    }
    Err(last_err.unwrap())
}

const BUCKET: &str = "test-bucket";

fn minio_image() -> ContainerRequest<GenericImage> {
    GenericImage::new(
        "public.ecr.aws/chainguard/minio",
        "latest@sha256:a05a4497e8dce3cb7a7a1bf1872ba5d30ea988f1e8c22c9e0920503761c4b5f1",
    )
    .with_exposed_port(9000.tcp())
    .with_wait_for(WaitFor::message_on_stderr("API: http"))
    .with_cmd(["server", "/data"])
}

/// Running MinIO container with a pre-built ObjectStore client.
struct MinioContext {
    _container: ContainerAsync<GenericImage>,
    store: Arc<dyn ObjectStore>,
}

impl MinioContext {
    /// Start MinIO, create bucket, and build an ObjectStore client.
    /// Returns `None` if Docker is not available.
    async fn start() -> Option<Self> {
        if !std::path::Path::new("/var/run/docker.sock").exists() {
            eprintln!("SKIPPED: Docker not available (no /var/run/docker.sock)");
            return None;
        }
        let container = start_with_retry(minio_image, 3).await.unwrap();
        let host = container.get_host().await.unwrap().to_string();
        let port = container.get_host_port_ipv4(9000).await.unwrap();

        // Create bucket by making the directory inside single-drive MinIO.
        let cmd = ExecCommand::new(vec!["sh", "-c", &format!("mkdir -p /data/{}", BUCKET)]);
        container.exec(cmd).await.unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;

        let store: Arc<dyn ObjectStore> = Arc::new(
            AmazonS3Builder::new()
                .with_endpoint(format!("http://{}:{}", host, port))
                .with_bucket_name(BUCKET)
                .with_access_key_id("minioadmin")
                .with_secret_access_key("minioadmin")
                .with_region("us-east-1")
                .with_allow_http(true)
                .build()
                .unwrap(),
        );

        Some(Self {
            _container: container,
            store,
        })
    }

    fn manifest_url(&self) -> String {
        format!("s3://{}/manifests/", BUCKET)
    }

    /// Generate test data, upload SSTs + manifest to MinIO, return expected kv data.
    async fn upload_keyspace(
        &self,
        test_data_dir: &std::path::Path,
        keyspace: &str,
        seed: u64,
    ) -> BTreeMap<String, Vec<u8>> {
        let gen = gen_test_data(test_data_dir, keyspace, seed);
        let s3_manifest = rewrite_manifest_to_s3(&self.store, &gen.manifest).await;
        upload_manifest(&self.store, &s3_manifest).await;
        gen.expected_data
    }

    /// Start a coordinator pointed at this MinIO and wait for initial reconciliation.
    async fn start_coordinator(&self) -> (Arc<Coordinator>, TempDir) {
        let data_dir = TempDir::new().unwrap();
        let config = StorageConfig {
            manifest_path: self.manifest_url(),
            data_dir: data_dir.path().to_path_buf(),
            poll_interval_secs: 1,
            ..Default::default()
        };

        let coordinator = Arc::new(Coordinator::new(config).with_object_store(self.store.clone()));
        coordinator.start().await.unwrap();

        tokio::time::timeout(
            Duration::from_secs(30),
            coordinator.wait_for_initial_reconcile(),
        )
        .await
        .expect("timed out waiting for initial reconcile");

        (coordinator, data_dir)
    }
}

/// Generate test data, then read the on-disk manifest back using our own types.
///
/// `brr_testgen` links a separate copy of `brr_storage`, so we cannot use
/// `generated.manifest` fields directly. Instead we read the JSON from disk
/// via `KeyspaceManifest::from_json()` to get the current crate's types.
struct GeneratedData {
    manifest: KeyspaceManifest,
    expected_data: BTreeMap<String, Vec<u8>>,
}

fn gen_test_data(test_data_dir: &std::path::Path, keyspace: &str, seed: u64) -> GeneratedData {
    let config = TestDataConfig {
        keyspace: keyspace.to_string(),
        num_keys: 50,

        num_slot_groups: 1,
        seed,
        ..Default::default()
    };
    let generated = generate_test_data(test_data_dir, &config).unwrap();

    // Read the manifest from disk using our own types to avoid cross-crate type mismatch
    let manifest_path = test_data_dir
        .join("manifests")
        .join(format!("{}.json", keyspace));
    let json = std::fs::read_to_string(&manifest_path).unwrap();
    let manifest = KeyspaceManifest::from_json(&json).unwrap();

    GeneratedData {
        manifest,
        expected_data: generated.expected_data,
    }
}

/// Upload a list of files to MinIO, returning new FileInfos with s3:// URLs.
async fn upload_files_to_s3(store: &dyn ObjectStore, files: &[FileInfo]) -> Vec<FileInfo> {
    let mut out = Vec::new();
    for file in files {
        let local_path = file.url().to_file_path().unwrap();
        let content = std::fs::read(&local_path).unwrap();
        let obj_path = format!("data/{}", file.store_filename());
        store
            .put(&ObjPath::from(obj_path.as_str()), content.into())
            .await
            .unwrap();
        let s3_url = format!("s3://{}/{}", BUCKET, obj_path);
        out.push(FileInfo::with_digest(&s3_url, file.checksum.clone(), file.size_bytes).unwrap());
    }
    out
}

/// Upload SST files to MinIO, returning a new manifest with s3:// URLs.
async fn rewrite_manifest_to_s3(
    store: &dyn ObjectStore,
    manifest: &KeyspaceManifest,
) -> KeyspaceManifest {
    let mut new_slot_groups = Vec::new();
    for slot_group in &manifest.slot_groups {
        new_slot_groups.push(SlotGroupSpec {
            start_slot: slot_group.start_slot,
            end_slot: slot_group.end_slot,
            base: upload_files_to_s3(store, &slot_group.base).await,
        });
    }

    KeyspaceManifest {
        keyspace: manifest.keyspace.clone(),
        version: manifest.version.clone(),
        remove: false,
        num_slot_groups: manifest.num_slot_groups,
        slot_groups: new_slot_groups,
        stale_after_secs: None,
    }
}

/// Upload a manifest JSON to MinIO.
async fn upload_manifest(store: &dyn ObjectStore, manifest: &KeyspaceManifest) {
    let obj_path = format!("manifests/{}.json", manifest.keyspace);
    store
        .put(
            &ObjPath::from(obj_path.as_str()),
            manifest.to_json().unwrap().into(),
        )
        .await
        .unwrap();
}

/// Assert that a storage backend returns the expected values for the given keys.
async fn assert_storage_matches(
    store: &KeyspaceStore,
    expected: &BTreeMap<String, Vec<u8>>,
    sample: usize,
) {
    let mut verified = 0;
    for (key, expected_val) in expected.iter().take(sample) {
        let storage_key = key.find(':').map_or(key.as_str(), |pos| &key[pos + 1..]);
        let actual = tokio_get(store, storage_key.as_bytes()).await.unwrap();
        assert_eq!(
            actual.as_deref(),
            Some(expected_val.as_slice()),
            "value mismatch for key '{}'",
            key
        );
        verified += 1;
    }
    assert!(verified > 0, "should verify at least some keys");
}

/// Poll a condition with timeout.
async fn wait_for<F, Fut>(timeout: Duration, poll_interval: Duration, check: F) -> bool
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let start = std::time::Instant::now();
    loop {
        if check().await {
            return true;
        }
        if start.elapsed() > timeout {
            return false;
        }
        tokio::time::sleep(poll_interval).await;
    }
}

// ============================================================================
// Tests
// ============================================================================

/// Test S3ManifestSource: fetch, caching, cache invalidation, and stale entry removal.
#[tokio::test]
async fn test_s3_manifest_source_fetch_and_caching() {
    let Some(minio) = MinioContext::start().await else {
        return;
    };

    // Generate and upload two keyspaces
    let temp = TempDir::new().unwrap();
    let gen_a = gen_test_data(temp.path(), "alpha", 1);
    let gen_b = gen_test_data(temp.path(), "beta", 2);

    let manifest_a = rewrite_manifest_to_s3(&minio.store, &gen_a.manifest).await;
    let manifest_b = rewrite_manifest_to_s3(&minio.store, &gen_b.manifest).await;
    upload_manifest(&minio.store, &manifest_a).await;
    upload_manifest(&minio.store, &manifest_b).await;

    // First fetch — both manifests, cache populated
    let mut source = S3ManifestSource::new(minio.manifest_url());
    source.set_object_store(minio.store.clone());
    let manifests = source.fetch_all().await.unwrap().manifests;
    assert_eq!(manifests.len(), 2);
    assert_eq!(source.cache_size(), 2);

    let ns_names: Vec<_> = manifests.iter().map(|m| m.keyspace.as_str()).collect();
    assert!(ns_names.contains(&"alpha"));
    assert!(ns_names.contains(&"beta"));

    // Second fetch — same etags, should be cache hits
    let manifests2 = source.fetch_all().await.unwrap().manifests;
    assert_eq!(manifests2.len(), 2);
    assert_eq!(source.cache_size(), 2);

    // Update one manifest (new version) — cache should invalidate
    let manifest_a_v2 = KeyspaceManifest {
        version: "v2".to_string(),
        ..manifest_a.clone()
    };
    upload_manifest(&minio.store, &manifest_a_v2).await;

    let manifests3 = source.fetch_all().await.unwrap().manifests;
    assert_eq!(manifests3.len(), 2);
    let alpha = manifests3.iter().find(|m| m.keyspace == "alpha").unwrap();
    assert_eq!(alpha.version, "v2", "updated manifest should be v2");

    // Delete one manifest — stale cache entry should be removed
    minio
        .store
        .delete(&ObjPath::from("manifests/beta.json"))
        .await
        .unwrap();

    let manifests4 = source.fetch_all().await.unwrap().manifests;
    assert_eq!(manifests4.len(), 1);
    assert_eq!(manifests4[0].keyspace, "alpha");
    assert_eq!(
        source.cache_size(),
        1,
        "stale cache entry should be removed"
    );
}

/// Test ContentStore::download with s3:// URLs.
#[tokio::test]
async fn test_s3_content_store_download() {
    let Some(minio) = MinioContext::start().await else {
        return;
    };

    // Generate test data and upload one SST file
    let temp = TempDir::new().unwrap();
    let gen = gen_test_data(temp.path(), "dltest", 10);
    let s3_manifest = rewrite_manifest_to_s3(&minio.store, &gen.manifest).await;
    let s3_file = &s3_manifest.slot_groups[0].base[0];

    // Download via S3
    let work_dir = TempDir::new().unwrap();
    let content_store = ContentStore::new(
        work_dir.path().join("store"),
        work_dir.path().join("staging"),
    );
    let mut downloader = Downloader::new();
    downloader.set_object_store(minio.store.clone());

    let (dest_path, digest) = downloader.download(&content_store, s3_file).await.unwrap();
    assert!(
        dest_path.exists(),
        "downloaded file should exist in staging"
    );
    assert_eq!(
        digest, s3_file.checksum,
        "inline-computed digest should match"
    );
    assert_eq!(
        std::fs::metadata(&dest_path).unwrap().len(),
        s3_file.size_bytes
    );

    // ensure_files: download + verify + move to store
    let downloaded = downloader
        .ensure_files_with_concurrency(&content_store, &[s3_file], 8)
        .await
        .unwrap();
    assert_eq!(downloaded, 1);
    assert!(content_store.contains(s3_file));

    // Second call: already in store, no re-download
    assert_eq!(
        downloader
            .ensure_files_with_concurrency(&content_store, &[s3_file], 8)
            .await
            .unwrap(),
        0
    );
}

/// Full lifecycle: generate → upload to MinIO → coordinator.start() → serve → stop.
#[tokio::test]
async fn test_s3_coordinator_full_lifecycle() {
    let Some(minio) = MinioContext::start().await else {
        return;
    };
    let temp = TempDir::new().unwrap();
    let expected = minio.upload_keyspace(temp.path(), "lifecycle", 42).await;

    let (coordinator, _data_dir) = minio.start_coordinator().await;

    let ready = wait_for(
        Duration::from_secs(30),
        Duration::from_millis(200),
        || async { coordinator.state_counts().ready > 0 },
    )
    .await;
    assert!(ready, "keyspace should become ready");

    let storage = coordinator.get_store("lifecycle").unwrap();
    assert_storage_matches(&storage, &expected, 10).await;

    coordinator.stop();
}

/// Coordinator detects a new keyspace added after initial reconciliation.
#[tokio::test]
async fn test_s3_coordinator_detects_new_keyspace() {
    let Some(minio) = MinioContext::start().await else {
        return;
    };

    // Start with "alpha" only
    let temp = TempDir::new().unwrap();
    let expected_a = minio.upload_keyspace(temp.path(), "alpha", 100).await;

    let (coordinator, _data_dir) = minio.start_coordinator().await;

    let alpha_ready = wait_for(
        Duration::from_secs(30),
        Duration::from_millis(200),
        || async { coordinator.state_counts().ready >= 1 },
    )
    .await;
    assert!(alpha_ready, "alpha should become ready");
    assert_storage_matches(&coordinator.get_store("alpha").unwrap(), &expected_a, 5).await;

    // Upload "beta" after coordinator is already running
    let temp2 = TempDir::new().unwrap();
    let expected_b = minio.upload_keyspace(temp2.path(), "beta", 200).await;

    let beta_detected = wait_for(
        Duration::from_secs(30),
        Duration::from_millis(500),
        || async { coordinator.contains_keyspace("beta") && coordinator.state_counts().ready >= 2 },
    )
    .await;
    assert!(beta_detected, "beta should be detected and become ready");
    assert_storage_matches(&coordinator.get_store("beta").unwrap(), &expected_b, 5).await;

    coordinator.stop();
}
