//! S3 (MinIO) access: container startup, bucket creation, and data sync.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context};
use futures::{StreamExt, TryStreamExt};
use object_store::aws::{AmazonS3Builder, AwsAuthorizer, AwsCredential};
use object_store::client::HttpRequestBody;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

/// MinIO image used by both backends (pinned by digest).
pub const MINIO_IMAGE: &str = "public.ecr.aws/chainguard/minio";
pub const MINIO_DIGEST: &str =
    "sha256:a05a4497e8dce3cb7a7a1bf1872ba5d30ea988f1e8c22c9e0920503761c4b5f1";

pub const ACCESS_KEY: &str = "minioadmin";
pub const SECRET_KEY: &str = "minioadmin";
pub const REGION: &str = "us-east-1";

/// Prefix under which a test's data directory is mirrored.
const DATA_PREFIX: &str = "data";

/// Credentials and flags a `brr-server` process needs to reach MinIO.
pub fn brr_env(endpoint: &str) -> Vec<(String, String)> {
    let mut env: Vec<(String, String)> = [
        ("AWS_ACCESS_KEY_ID", ACCESS_KEY),
        ("AWS_SECRET_ACCESS_KEY", SECRET_KEY),
        ("AWS_DEFAULT_REGION", REGION),
        ("AWS_ALLOW_HTTP", "true"),
        ("AWS_REQUEST_CHECKSUM_CALCULATION", "WHEN_REQUIRED"),
        ("AWS_EC2_METADATA_DISABLED", "true"),
        ("AWS_ENDPOINT", endpoint),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    for passthrough in ["PATH", "HOME", "BRR_NUM_THREADS", "RUST_LOG"] {
        if let Ok(v) = std::env::var(passthrough) {
            env.push((passthrough.to_string(), v));
        }
    }
    env
}

/// One bucket on one S3 endpoint, plus the container that serves it when the
/// harness started MinIO itself.
pub struct S3Store {
    pub endpoint: String,
    pub bucket: String,
    store: Arc<dyn ObjectStore>,
    _container: Option<ContainerAsync<GenericImage>>,
}

impl S3Store {
    /// Start a dedicated MinIO container and create `bucket` in it.
    pub async fn start_minio(bucket: &str) -> anyhow::Result<Self> {
        let container = start_minio_container().await?;
        let host = container.get_host().await?.to_string();
        let port = container.get_host_port_ipv4(9000).await?;
        let mut s3 = Self::connect(&format!("http://{host}:{port}"), bucket).await?;
        s3._container = Some(container);
        Ok(s3)
    }

    /// Use an already-running S3 endpoint, creating `bucket` if needed.
    pub async fn connect(endpoint: &str, bucket: &str) -> anyhow::Result<Self> {
        create_bucket(endpoint, bucket).await?;
        let store: Arc<dyn ObjectStore> = Arc::new(
            AmazonS3Builder::new()
                .with_endpoint(endpoint)
                .with_bucket_name(bucket)
                .with_access_key_id(ACCESS_KEY)
                .with_secret_access_key(SECRET_KEY)
                .with_region(REGION)
                .with_allow_http(true)
                .build()?,
        );
        Ok(Self {
            endpoint: endpoint.to_string(),
            bucket: bucket.to_string(),
            store,
            _container: None,
        })
    }

    /// S3 URL of the manifests directory the servers poll.
    pub fn manifest_url(&self) -> String {
        format!("s3://{}/{DATA_PREFIX}/manifests/", self.bucket)
    }

    /// Rewrite manifests to point at S3, then mirror `data_dir` to
    /// `s3://<bucket>/data/`, deleting remote objects that no longer exist
    /// locally (so removing a manifest file removes its keyspace).
    ///
    /// Data files go up before manifests so a server never sees a manifest
    /// whose SSTs are missing.
    pub async fn upload(&self, data_dir: &Path) -> anyhow::Result<()> {
        let data_dir = data_dir
            .canonicalize()
            .with_context(|| format!("canonicalize {}", data_dir.display()))?;
        rewrite_manifests(&data_dir, &self.bucket)?;

        let mut files = Vec::new();
        collect_files(&data_dir, &mut files)?;
        let (manifests, data): (Vec<_>, Vec<_>) = files.into_iter().partition(|p| {
            p.strip_prefix(&data_dir)
                .is_ok_and(|rel| rel.starts_with("manifests"))
        });

        let mut local = BTreeSet::new();
        for batch in [data, manifests] {
            let keys: Vec<(PathBuf, ObjPath)> = batch
                .into_iter()
                .map(|p| {
                    let rel = p.strip_prefix(&data_dir).expect("collected under data_dir");
                    let key = ObjPath::from(format!("{DATA_PREFIX}/{}", rel.display()));
                    (p, key)
                })
                .collect();
            local.extend(keys.iter().map(|(_, k)| k.clone()));
            futures::stream::iter(keys)
                .map(|(path, key)| {
                    let store = Arc::clone(&self.store);
                    async move {
                        let bytes = tokio::fs::read(&path).await?;
                        store
                            .put(&key, PutPayload::from(bytes))
                            .await
                            .with_context(|| format!("upload {key}"))?;
                        anyhow::Ok(())
                    }
                })
                .buffer_unordered(32)
                .try_collect::<Vec<_>>()
                .await?;
        }

        let remote: Vec<ObjPath> = self
            .store
            .list(Some(&ObjPath::from(DATA_PREFIX)))
            .map_ok(|meta| meta.location)
            .try_collect()
            .await?;
        for key in remote.into_iter().filter(|k| !local.contains(k)) {
            self.store
                .delete(&key)
                .await
                .with_context(|| format!("delete stale {key}"))?;
        }
        Ok(())
    }
}

async fn start_minio_container() -> anyhow::Result<ContainerAsync<GenericImage>> {
    let mut attempt = 0;
    loop {
        let request = GenericImage::new(MINIO_IMAGE, &format!("latest@{MINIO_DIGEST}"))
            .with_exposed_port(9000.tcp())
            .with_wait_for(WaitFor::message_on_stderr("API: http"))
            .with_env_var("MINIO_ROOT_USER", ACCESS_KEY)
            .with_env_var("MINIO_ROOT_PASSWORD", SECRET_KEY)
            .with_cmd(["server", "/data"]);
        match request.start().await {
            Ok(container) => return Ok(container),
            // Image pulls occasionally fail mid-stream; retry with backoff.
            Err(err) if attempt < 3 => {
                eprintln!(
                    "MinIO start attempt {} failed: {err}; retrying",
                    attempt + 1
                );
                tokio::time::sleep(Duration::from_secs(2u64.pow(attempt))).await;
                attempt += 1;
            }
            Err(err) => return Err(err).context("start MinIO container"),
        }
    }
}

/// Create `bucket` with a SigV4-signed `PUT /<bucket>`; an existing bucket
/// is not an error. Retries while MinIO finishes starting.
async fn create_bucket(endpoint: &str, bucket: &str) -> anyhow::Result<()> {
    let credential = AwsCredential {
        key_id: ACCESS_KEY.to_string(),
        secret_key: SECRET_KEY.to_string(),
        token: None,
    };
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()?;
    let url = format!("{}/{bucket}", endpoint.trim_end_matches('/'));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let mut request = http::Request::builder()
            .method(http::Method::PUT)
            .uri(&url)
            .body(HttpRequestBody::empty())?;
        AwsAuthorizer::new(&credential, "s3", REGION).authorize(&mut request, None);
        let result = client
            .put(&url)
            .headers(request.headers().clone())
            .send()
            .await;
        let last = match result {
            Ok(resp) if resp.status().is_success() => return Ok(()),
            Ok(resp) => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                if body.contains("BucketAlreadyOwnedByYou") || body.contains("BucketAlreadyExists")
                {
                    return Ok(());
                }
                format!("{status}: {body}")
            }
            Err(err) => err.to_string(),
        };
        if tokio::time::Instant::now() >= deadline {
            bail!("create bucket {bucket} at {endpoint}: {last}");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Rewrite `file://<data_dir>/` URLs in manifest JSON to `s3://<bucket>/data/`.
fn rewrite_manifests(data_dir: &Path, bucket: &str) -> anyhow::Result<()> {
    let manifests = data_dir.join("manifests");
    if !manifests.is_dir() {
        return Ok(());
    }
    let from = format!("file://{}/", data_dir.display());
    let to = format!("s3://{bucket}/{DATA_PREFIX}/");
    for entry in std::fs::read_dir(&manifests)? {
        let path = entry?.path();
        if path.extension().is_none_or(|ext| ext != "json") {
            continue;
        }
        let content = std::fs::read_to_string(&path)?;
        let rewritten = content.replace(&from, &to);
        if rewritten != content {
            std::fs::write(&path, rewritten)?;
        }
    }
    Ok(())
}

fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) -> anyhow::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            collect_files(&path, out)?;
        } else {
            out.push(path);
        }
    }
    Ok(())
}
