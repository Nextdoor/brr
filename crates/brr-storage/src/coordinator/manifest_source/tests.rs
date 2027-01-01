use super::*;
use object_store::memory::InMemory;
use object_store::PutPayload;
use std::fs;
use tempfile::TempDir;

fn make_manifest_json(keyspace: &str) -> String {
    format!(
        r#"{{
            "keyspace": "{}",
            "version": "v1",
            "num_slot_groups": 1,
            "slot_groups": [{{
                "start_slot": 0,
                "end_slot": 16383,
                "base": [{{
                    "path": "s3://bucket/{}/data.sst",
                    "checksum": "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
                    "size_bytes": 1000
                }}]
            }}]
        }}"#,
        keyspace, keyspace
    )
}

fn make_empty_shard_manifest_json(keyspace: &str) -> String {
    format!(
        r#"{{
            "keyspace": "{}",
            "version": "v1",
            "num_slot_groups": 1,
            "slot_groups": [{{
                "start_slot": 0,
                "end_slot": 16383,
                "base": []
            }}]
        }}"#,
        keyspace
    )
}

#[tokio::test]
async fn test_filesystem_fetch_all() {
    let temp_dir = TempDir::new().unwrap();

    fs::write(
        temp_dir.path().join("users.json"),
        make_manifest_json("users"),
    )
    .unwrap();
    fs::write(
        temp_dir.path().join("products.json"),
        make_manifest_json("products"),
    )
    .unwrap();

    let mut source = FilesystemManifestSource::new(temp_dir.path());
    let manifests = source.fetch_all().await.unwrap().manifests;

    assert_eq!(manifests.len(), 2);
    assert_eq!(manifests[0].keyspace, "products");
    assert_eq!(manifests[1].keyspace, "users");
}

#[tokio::test]
async fn test_manifest_source_selects_filesystem() {
    let temp_dir = TempDir::new().unwrap();

    fs::write(
        temp_dir.path().join("test.json"),
        make_manifest_json("test"),
    )
    .unwrap();

    let mut source = ManifestSource::new(temp_dir.path().to_string_lossy().to_string());
    let manifests = source.fetch_all().await.unwrap().manifests;

    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].keyspace, "test");
}

#[tokio::test]
async fn test_manifest_source_file_prefix() {
    let temp_dir = TempDir::new().unwrap();

    fs::write(
        temp_dir.path().join("test.json"),
        make_manifest_json("test"),
    )
    .unwrap();

    let path = format!("file://{}", temp_dir.path().display());
    let mut source = ManifestSource::new(path);
    let manifests = source.fetch_all().await.unwrap().manifests;

    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].keyspace, "test");
}

#[tokio::test]
async fn test_keyspace_mismatch_is_reported_against_the_filename() {
    let temp_dir = TempDir::new().unwrap();

    fs::write(
        temp_dir.path().join("wrong.json"),
        make_manifest_json("correct_keyspace"),
    )
    .unwrap();
    fs::write(
        temp_dir.path().join("users.json"),
        make_manifest_json("users"),
    )
    .unwrap();

    let mut source = ManifestSource::new(temp_dir.path().to_string_lossy().to_string());
    let set = source.fetch_all().await.unwrap();

    assert_eq!(set.manifests.len(), 1);
    assert_eq!(set.manifests[0].keyspace, "users");
    assert_eq!(set.invalid.len(), 1);
    assert_eq!(set.invalid[0].keyspace, "wrong");
    assert!(
        set.invalid[0].reason.contains("doesn't match"),
        "{}",
        set.invalid[0].reason
    );
}

#[tokio::test]
async fn test_empty_directory() {
    let temp_dir = TempDir::new().unwrap();

    let mut source = ManifestSource::new(temp_dir.path().to_string_lossy().to_string());
    let manifests = source.fetch_all().await.unwrap().manifests;

    assert!(manifests.is_empty());
}

#[tokio::test]
async fn test_fetch_all_accepts_empty_shard_files() {
    let temp_dir = TempDir::new().unwrap();

    fs::write(
        temp_dir.path().join("bridge_canary_brr.json"),
        make_empty_shard_manifest_json("bridge_canary_brr"),
    )
    .unwrap();

    let mut source = ManifestSource::new(temp_dir.path().to_string_lossy().to_string());
    let manifests = source.fetch_all().await.unwrap().manifests;

    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].keyspace, "bridge_canary_brr");
    assert_eq!(manifests[0].slot_groups.len(), 1);
    assert!(manifests[0].slot_groups[0].base.is_empty());
}

#[tokio::test]
async fn test_filesystem_unreadable_manifest_fails_the_whole_fetch() {
    // Skipping the file would make its keyspace look deleted.
    let temp_dir = TempDir::new().unwrap();
    fs::write(
        temp_dir.path().join("users.json"),
        make_manifest_json("users"),
    )
    .unwrap();
    let broken = temp_dir.path().join("broken.json");
    let mut source = FilesystemManifestSource::new(temp_dir.path());

    // A dangling symlink fails to open; a directory opens but fails to read.
    std::os::unix::fs::symlink(temp_dir.path().join("missing"), &broken).unwrap();
    assert_file_error(source.fetch_all().await, &broken);
    fs::remove_file(&broken).unwrap();
    fs::create_dir(&broken).unwrap();
    assert_file_error(source.fetch_all().await, &broken);
}

fn assert_file_error(result: Result<ManifestSet, ManifestSourceError>, expected: &std::path::Path) {
    match result {
        Err(ManifestSourceError::FileError { path, .. }) => {
            assert_eq!(path, expected.display().to_string());
        }
        other => panic!("expected a file error for {expected:?}, got {other:?}"),
    }
}

#[tokio::test]
async fn test_nonexistent_directory() {
    let mut source = ManifestSource::new("/nonexistent/path/to/manifests".to_string());
    let result = source.fetch_all().await;

    assert!(result.is_err());
    assert!(matches!(
        result.unwrap_err(),
        ManifestSourceError::DirectoryReadError { .. }
    ));
}

#[tokio::test]
async fn test_filesystem_skips_empty_keyspace_filename() {
    let temp_dir = TempDir::new().unwrap();

    // A file named ".json" has an empty keyspace after stripping the extension
    fs::write(temp_dir.path().join(".json"), make_manifest_json("")).unwrap();
    // Also add a valid manifest to ensure processing continues
    fs::write(
        temp_dir.path().join("valid.json"),
        make_manifest_json("valid"),
    )
    .unwrap();

    let mut source = FilesystemManifestSource::new(temp_dir.path());
    let set = source.fetch_all().await.unwrap();

    assert_eq!(set.manifests.len(), 1);
    assert_eq!(set.manifests[0].keyspace, "valid");
    // Nor may it show up as a keyspace with an empty name that is held back.
    assert!(set.invalid.is_empty(), "{:?}", set.invalid);
}

#[tokio::test]
async fn test_filesystem_parse_error_is_reported_and_other_manifests_still_load() {
    let temp_dir = TempDir::new().unwrap();

    fs::write(temp_dir.path().join("broken.json"), "not valid json {{{").unwrap();
    fs::write(temp_dir.path().join("not_utf8.json"), [0xff, 0xfe, 0x00]).unwrap();
    fs::write(
        temp_dir.path().join("users.json"),
        make_manifest_json("users"),
    )
    .unwrap();

    let mut source = FilesystemManifestSource::new(temp_dir.path());
    let set = source.fetch_all().await.unwrap();

    assert_eq!(set.manifests.len(), 1);
    assert_eq!(set.manifests[0].keyspace, "users");
    let invalid: Vec<&str> = set.invalid.iter().map(|m| m.keyspace.as_str()).collect();
    assert_eq!(invalid, vec!["broken", "not_utf8"]);
    assert!(set.invalid[0]
        .reason
        .contains("Failed to parse manifest for 'broken'"));
}

#[tokio::test]
async fn test_skips_non_json_files() {
    let temp_dir = TempDir::new().unwrap();

    fs::write(
        temp_dir.path().join("valid.json"),
        make_manifest_json("valid"),
    )
    .unwrap();
    fs::write(temp_dir.path().join("readme.txt"), "ignored").unwrap();
    fs::write(temp_dir.path().join("data.json.bak"), "ignored").unwrap();

    let mut source = ManifestSource::new(temp_dir.path().to_string_lossy().to_string());
    let manifests = source.fetch_all().await.unwrap().manifests;

    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].keyspace, "valid");
}

#[tokio::test]
async fn test_filesystem_drops_legacy_removal_manifest() {
    let temp_dir = TempDir::new().unwrap();

    fs::write(
        temp_dir.path().join("users.json"),
        make_manifest_json("users"),
    )
    .unwrap();
    fs::write(
        temp_dir.path().join("deprecated.json"),
        r#"{"keyspace": "deprecated", "remove": true}"#,
    )
    .unwrap();

    let mut source = FilesystemManifestSource::new(temp_dir.path());
    let manifests = source.fetch_all().await.unwrap().manifests;

    // The legacy removal manifest behaves like a deleted manifest file.
    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].keyspace, "users");
}

#[tokio::test]
async fn test_s3_parse_error_is_reported_and_retried_next_poll() {
    let store = Arc::new(InMemory::new());
    for (key, body) in [
        ("manifests/users.json", make_manifest_json("users")),
        ("manifests/broken.json", "not valid json {{{".to_string()),
    ] {
        store
            .put(&ObjPath::from(key), PutPayload::from_bytes(body.into()))
            .await
            .unwrap();
    }

    let mut source = S3ManifestSource::new("s3://bucket/manifests/");
    source.set_object_store(store.clone());

    let set = source.fetch_all().await.unwrap();
    assert_eq!(set.manifests.len(), 1);
    assert_eq!(set.manifests[0].keyspace, "users");
    assert_eq!(set.invalid.len(), 1);
    assert_eq!(set.invalid[0].keyspace, "broken");
    assert_eq!(
        source.cache_size(),
        2,
        "the parse failure is cached by etag like a parsed manifest"
    );

    let again = source.fetch_all().await.unwrap();
    assert_eq!(again.manifests.len(), 1);
    assert_eq!(again.invalid.len(), 1);
    assert_eq!(again.invalid[0].reason, set.invalid[0].reason);

    store
        .put(
            &ObjPath::from("manifests/broken.json"),
            PutPayload::from_bytes(make_manifest_json("broken").into()),
        )
        .await
        .unwrap();
    let set = source.fetch_all().await.unwrap();
    assert_eq!(set.manifests.len(), 2);
    assert!(set.invalid.is_empty());
}

#[tokio::test]
async fn test_s3_fetch_all_drops_legacy_removal_manifest() {
    let store = Arc::new(InMemory::new());

    store
        .put(
            &ObjPath::from("manifests/users.json"),
            PutPayload::from_bytes(make_manifest_json("users").into()),
        )
        .await
        .unwrap();
    store
        .put(
            &ObjPath::from("manifests/deprecated.json"),
            PutPayload::from_bytes(r#"{"keyspace": "deprecated", "remove": true}"#.into()),
        )
        .await
        .unwrap();

    let mut source = S3ManifestSource::new("s3://bucket/manifests/");
    source.set_object_store(store);

    let manifests = source.fetch_all().await.unwrap().manifests;
    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].keyspace, "users");

    // The removal manifest stays cached so it is not refetched each poll.
    assert_eq!(source.cache_size(), 2);
    let manifests = source.fetch_all().await.unwrap().manifests;
    assert_eq!(manifests.len(), 1);
}

#[tokio::test]
async fn test_s3_fetch_all_does_not_recurse_under_manifest_prefix() {
    let store = Arc::new(InMemory::new());

    store
        .put(
            &ObjPath::from("manifests/top_level.json"),
            PutPayload::from_bytes(make_manifest_json("top_level").into()),
        )
        .await
        .unwrap();
    store
        .put(
            &ObjPath::from("manifests/nested/should_be_ignored.json"),
            PutPayload::from_bytes(make_manifest_json("should_be_ignored").into()),
        )
        .await
        .unwrap();

    let mut source = S3ManifestSource::new("s3://bucket/manifests/");
    source.set_object_store(store);

    let manifests = source.fetch_all().await.unwrap().manifests;
    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].keyspace, "top_level");
}

#[tokio::test]
async fn test_s3_fetch_all_cache_hit_on_second_call() {
    let store = Arc::new(InMemory::new());

    store
        .put(
            &ObjPath::from("manifests/cached.json"),
            PutPayload::from_bytes(make_manifest_json("cached").into()),
        )
        .await
        .unwrap();

    let mut source = S3ManifestSource::new("s3://bucket/manifests/");
    source.set_object_store(store);

    // First call: cache miss — fetches from store
    let manifests = source.fetch_all().await.unwrap().manifests;
    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].keyspace, "cached");
    assert_eq!(source.cache_size(), 1);

    // Second call: cache hit (same etag)
    let manifests = source.fetch_all().await.unwrap().manifests;
    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].keyspace, "cached");
}

#[tokio::test]
async fn test_s3_fetch_all_stale_cache_evicted() {
    let store = Arc::new(InMemory::new());

    store
        .put(
            &ObjPath::from("manifests/ephemeral.json"),
            PutPayload::from_bytes(make_manifest_json("ephemeral").into()),
        )
        .await
        .unwrap();

    let mut source = S3ManifestSource::new("s3://bucket/manifests/");
    source.set_object_store(store.clone());

    let manifests = source.fetch_all().await.unwrap().manifests;
    assert_eq!(manifests.len(), 1);
    assert_eq!(source.cache_size(), 1);

    // Remove the manifest from the store
    store
        .delete(&ObjPath::from("manifests/ephemeral.json"))
        .await
        .unwrap();

    // Next fetch: stale cache entry should be evicted
    let manifests = source.fetch_all().await.unwrap().manifests;
    assert_eq!(manifests.len(), 0);
    assert_eq!(source.cache_size(), 0);
}

// =====================================================================
// classify_object_store_error / credential_hint_from_message / hint()
// =====================================================================

/// Helper: build a fake `object_store::Error::Generic`.
fn generic_err(msg: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "test",
        source: msg.into(),
    }
}

// -- Typed variant tests (the primary classification path) -----------

#[test]
fn test_classify_unauthenticated_variant() {
    let err = object_store::Error::Unauthenticated {
        path: "s3://bucket/key".into(),
        source: "missing credentials".into(),
    };
    assert!(matches!(
        classify_object_store_error(&err),
        Some(ObjectStoreHint::CredentialsUnavailable)
    ));
}

#[test]
fn test_classify_permission_denied_variant() {
    let err = object_store::Error::PermissionDenied {
        path: "s3://bucket/key".into(),
        source: "forbidden".into(),
    };
    assert!(matches!(
        classify_object_store_error(&err),
        Some(ObjectStoreHint::AccessDenied)
    ));
}

// -- Generic-variant fallback (string heuristics) --------------------

#[test]
fn test_classify_generic_with_expired_token() {
    let err = generic_err("ExpiredToken: The security token is expired");
    assert!(matches!(
        classify_object_store_error(&err),
        Some(ObjectStoreHint::ExpiredToken)
    ));
}

#[test]
fn test_classify_generic_with_expired_token_lowercase() {
    let err = generic_err("Request failed due to expired token");
    assert!(matches!(
        classify_object_store_error(&err),
        Some(ObjectStoreHint::ExpiredToken)
    ));
}

#[test]
fn test_classify_generic_with_imds_ip() {
    let err = generic_err(
        "Error after 10 retries, source: error sending request for url (http://169.254.169.254/latest/api/token)",
    );
    assert!(matches!(
        classify_object_store_error(&err),
        Some(ObjectStoreHint::CredentialsUnavailable)
    ));
}

#[test]
fn test_classify_generic_with_imds_path() {
    let err = generic_err("error sending request for url /latest/api/token");
    assert!(matches!(
        classify_object_store_error(&err),
        Some(ObjectStoreHint::CredentialsUnavailable)
    ));
}

#[test]
fn test_classify_generic_no_hint() {
    let err = generic_err("connection timeout");
    assert!(classify_object_store_error(&err).is_none());
}

#[test]
fn test_classify_not_found_no_hint() {
    let err = object_store::Error::NotFound {
        path: "s3://bucket/missing".into(),
        source: "not found".into(),
    };
    assert!(classify_object_store_error(&err).is_none());
}

// -- object_store_error() integration --------------------------------

#[test]
fn test_object_store_error_with_typed_unauthenticated() {
    let err = object_store::Error::Unauthenticated {
        path: "key".into(),
        source: "no creds".into(),
    };
    let e = object_store_error("s3://bucket/prefix/", &err);
    match &e {
        ManifestSourceError::ObjectStoreError { url, hint, .. } => {
            assert_eq!(url, "s3://bucket/prefix/");
            assert!(matches!(
                hint,
                Some(ObjectStoreHint::CredentialsUnavailable)
            ));
        }
        other => panic!("expected ObjectStoreError, got {other:?}"),
    }
}

#[test]
fn test_object_store_error_with_generic_no_hint() {
    let err = generic_err("connection reset");
    let e = object_store_error("s3://bucket/prefix/", &err);
    match &e {
        ManifestSourceError::ObjectStoreError { error, hint, .. } => {
            assert!(error.contains("connection reset"));
            assert!(hint.is_none());
        }
        other => panic!("expected ObjectStoreError, got {other:?}"),
    }
}

// -- ManifestSourceError::hint() accessor ----------------------------

#[test]
fn test_manifest_source_error_hint_method() {
    // ObjectStoreError with hint
    let err = object_store::Error::PermissionDenied {
        path: "k".into(),
        source: "denied".into(),
    };
    let e = object_store_error("s3://b/p", &err);
    assert!(matches!(e.hint(), Some(ObjectStoreHint::AccessDenied)));

    // ObjectStoreError without hint
    let e = object_store_error("s3://b/p", &generic_err("timeout"));
    assert!(e.hint().is_none());

    // Non-ObjectStoreError variant
    let e = ManifestSourceError::InvalidUrl("bad".into());
    assert!(e.hint().is_none());
}

// -- Display output --------------------------------------------------

#[test]
fn test_object_store_hint_display() {
    let h = ObjectStoreHint::CredentialsUnavailable;
    let msg = h.to_string();
    assert!(
        msg.contains("IMDS"),
        "CredentialsUnavailable should mention IMDS: {msg}"
    );

    let h = ObjectStoreHint::AccessDenied;
    let msg = h.to_string();
    assert!(
        msg.contains("s3:ListBucket"),
        "AccessDenied should mention required permissions: {msg}"
    );

    let h = ObjectStoreHint::ExpiredToken;
    let msg = h.to_string();
    assert!(
        msg.contains("expired"),
        "ExpiredToken should mention expiry: {msg}"
    );
}

#[tokio::test]
async fn test_filesystem_reports_when_each_manifest_was_written() {
    let temp_dir = TempDir::new().unwrap();
    fs::write(
        temp_dir.path().join("users.json"),
        make_manifest_json("users"),
    )
    .unwrap();
    fs::write(temp_dir.path().join("broken.json"), "not valid json").unwrap();
    let written = chrono::Utc::now();

    let set = FilesystemManifestSource::new(temp_dir.path())
        .fetch_all()
        .await
        .unwrap();

    let mut keyspaces: Vec<&str> = set.modified.keys().map(String::as_str).collect();
    keyspaces.sort();
    assert_eq!(keyspaces, vec!["broken", "users"]);
    let users = set.modified["users"];
    assert!((written - users).num_seconds().abs() < 60, "{users}");
}

#[tokio::test]
async fn test_s3_reports_when_each_manifest_was_written() {
    let store = Arc::new(InMemory::new());
    for (key, body) in [
        ("manifests/users.json", make_manifest_json("users")),
        ("manifests/broken.json", "not valid json".to_string()),
    ] {
        store
            .put(&ObjPath::from(key), PutPayload::from_bytes(body.into()))
            .await
            .unwrap();
    }
    let users_meta = store
        .head(&ObjPath::from("manifests/users.json"))
        .await
        .unwrap();

    let mut source = S3ManifestSource::new("s3://bucket/manifests/");
    source.set_object_store(store.clone());
    let set = source.fetch_all().await.unwrap();

    assert_eq!(set.modified.get("users"), Some(&users_meta.last_modified));
    assert!(set.modified.contains_key("broken"));
}

#[tokio::test]
async fn test_filesystem_reports_a_symlinked_manifests_target_write_time() {
    let temp_dir = TempDir::new().unwrap();
    let manifest_dir = temp_dir.path().join("manifests");
    fs::create_dir(&manifest_dir).unwrap();
    let target = temp_dir.path().join("users-v2.json");
    fs::write(&target, make_manifest_json("users")).unwrap();
    let written = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    fs::File::options()
        .write(true)
        .open(&target)
        .unwrap()
        .set_modified(written)
        .unwrap();
    std::os::unix::fs::symlink(&target, manifest_dir.join("users.json")).unwrap();

    let set = FilesystemManifestSource::new(&manifest_dir)
        .fetch_all()
        .await
        .unwrap();

    assert_eq!(set.manifests.len(), 1);
    assert_eq!(
        set.modified.get("users"),
        Some(&DateTime::<Utc>::from(written)),
        "the age must follow the file brr reads, not the link"
    );
}

/// Lists `inner`'s objects under one fixed ETag and a settable LastModified,
/// and counts GETs: a stand-in for a byte-identical S3 rewrite, which keeps
/// its ETag while LastModified advances. Can also fail one object's GET.
mod relisted_store {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    use async_trait::async_trait;
    use chrono::{DateTime, Utc};
    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
        ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
    };

    #[derive(Debug, Clone, Copy, PartialEq)]
    pub(super) enum GetFault {
        /// The GET itself fails.
        Request,
        /// The GET succeeds, then reading the body fails.
        Body,
    }

    #[derive(Debug)]
    pub(super) struct RelistedStore {
        pub(super) inner: InMemory,
        pub(super) last_modified: Mutex<DateTime<Utc>>,
        /// The ETag of every object.
        pub(super) etag: Mutex<Option<String>>,
        pub(super) gets: AtomicUsize,
        /// When set, a GET returns this ETag and LastModified instead, as if
        /// the object was overwritten after the LIST.
        pub(super) overwritten: Mutex<Option<(String, DateTime<Utc>)>>,
        /// When set, GETs of this object fail.
        pub(super) fault: Mutex<Option<(Path, GetFault)>>,
    }

    impl RelistedStore {
        pub(super) fn new(last_modified: DateTime<Utc>) -> Self {
            Self {
                inner: InMemory::new(),
                last_modified: Mutex::new(last_modified),
                etag: Mutex::new(Some("unchanged".to_string())),
                gets: AtomicUsize::new(0),
                overwritten: Mutex::new(None),
                fault: Mutex::new(None),
            }
        }

        fn relist(&self, mut meta: ObjectMeta) -> ObjectMeta {
            meta.e_tag = self.etag.lock().unwrap().clone();
            meta.last_modified = *self.last_modified.lock().unwrap();
            meta
        }
    }

    impl std::fmt::Display for RelistedStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "RelistedStore")
        }
    }

    #[async_trait]
    impl ObjectStore for RelistedStore {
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
            self.gets.fetch_add(1, Ordering::SeqCst);
            let fault = self.fault.lock().unwrap().clone();
            let fault = fault.and_then(|(path, fault)| (path == *location).then_some(fault));
            let injected = || object_store::Error::Generic {
                store: "RelistedStore",
                source: "injected fault".into(),
            };
            if fault == Some(GetFault::Request) {
                return Err(injected());
            }
            let mut result = self.inner.get_opts(location, options).await?;
            if fault == Some(GetFault::Body) {
                let body = futures::stream::iter([Err(injected())]);
                result.payload = GetResultPayload::Stream(Box::pin(body));
            }
            result.meta = self.relist(result.meta);
            if let Some((etag, last_modified)) = self.overwritten.lock().unwrap().clone() {
                result.meta.e_tag = Some(etag);
                result.meta.last_modified = last_modified;
            }
            Ok(result)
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
            let mut listed = self.inner.list_with_delimiter(prefix).await?;
            listed.objects = listed.objects.into_iter().map(|m| self.relist(m)).collect();
            Ok(listed)
        }

        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }
}

/// A byte-identical rewrite keeps the S3 ETag, so the manifest comes from the
/// cache, but the listing's newer LastModified must still reach `modified`, or
/// a publisher that keeps rewriting the same bytes would look stale.
#[tokio::test]
async fn test_s3_cache_hit_still_reports_the_listings_write_time() {
    use std::sync::atomic::Ordering;

    let first = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let store = Arc::new(relisted_store::RelistedStore::new(first));
    store
        .put(
            &ObjPath::from("manifests/users.json"),
            PutPayload::from_bytes(make_manifest_json("users").into()),
        )
        .await
        .unwrap();
    let mut source = S3ManifestSource::new("s3://bucket/manifests/");
    source.set_object_store(store.clone());

    let set = source.fetch_all().await.unwrap();
    assert_eq!(set.modified.get("users"), Some(&first));
    assert_eq!(store.gets.load(Ordering::SeqCst), 1);

    let rewritten = first + chrono::Duration::hours(1);
    *store.last_modified.lock().unwrap() = rewritten;
    let set = source.fetch_all().await.unwrap();
    assert_eq!(
        store.gets.load(Ordering::SeqCst),
        1,
        "an unchanged ETag must be served from the cache"
    );
    assert_eq!(set.manifests.len(), 1);
    assert_eq!(set.modified.get("users"), Some(&rewritten));
}

/// An object overwritten between LIST and GET is dated by the GET: the age
/// must belong to the manifest that was read, not to the one that was listed.
#[tokio::test]
async fn test_s3_overwrite_between_list_and_get_reports_the_read_objects_write_time() {
    let listed = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let read = listed + chrono::Duration::hours(1);
    let store = Arc::new(relisted_store::RelistedStore::new(listed));
    store
        .put(
            &ObjPath::from("manifests/users.json"),
            PutPayload::from_bytes(make_manifest_json("users").into()),
        )
        .await
        .unwrap();
    *store.overwritten.lock().unwrap() = Some(("overwritten".to_string(), read));
    let mut source = S3ManifestSource::new("s3://bucket/manifests/");
    source.set_object_store(store.clone());

    let set = source.fetch_all().await.unwrap();

    assert_eq!(set.manifests.len(), 1);
    assert_eq!(set.modified.get("users"), Some(&read));
}

/// A manifest that is listed but cannot be fetched must fail the whole fetch:
/// skipping it would make its keyspace look deleted.
#[tokio::test]
async fn test_s3_unreadable_manifest_fails_the_whole_fetch() {
    use relisted_store::GetFault;

    let store = Arc::new(relisted_store::RelistedStore::new(Utc::now()));
    for keyspace in ["broken", "users"] {
        store
            .put(
                &ObjPath::from(format!("manifests/{keyspace}.json")),
                PutPayload::from_bytes(make_manifest_json(keyspace).into()),
            )
            .await
            .unwrap();
    }
    let broken = ObjPath::from("manifests/broken.json");

    for fault in [GetFault::Request, GetFault::Body] {
        let mut source = S3ManifestSource::new("s3://bucket/manifests/");
        source.set_object_store(store.clone());

        *store.fault.lock().unwrap() = Some((broken.clone(), fault));
        match source.fetch_all().await {
            Err(ManifestSourceError::ObjectStoreError { url, error, .. }) => {
                assert_eq!(url, broken.as_ref(), "{fault:?}");
                assert!(error.contains("injected fault"), "{fault:?}: {error}");
            }
            other => panic!("{fault:?}: expected an object store error, got {other:?}"),
        }

        // The failure is not cached: the next poll sees both keyspaces.
        *store.fault.lock().unwrap() = None;
        let set = source.fetch_all().await.unwrap();
        let names: Vec<_> = set.manifests.iter().map(|m| m.keyspace.as_str()).collect();
        assert_eq!(names, ["broken", "users"], "{fault:?}");
        assert!(set.invalid.is_empty(), "{fault:?}");
    }
}

/// A partial listing would make the keyspaces after the error look unlisted.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_a_listing_that_breaks_off_fails_the_fetch() {
    let broken = crate::tests::broken_dir::BrokenDir::new();
    let err = FilesystemManifestSource::new(broken.path())
        .fetch_all()
        .await
        .unwrap_err();
    let is_read_error = matches!(err, ManifestSourceError::DirectoryReadError { .. });
    assert!(is_read_error, "{err:?}");
}

#[test]
fn a_failed_fetch_is_counted_under_its_cause() {
    use ManifestFetchFailureReason as Reason;
    let store = "test";
    let denied = object_store::Error::PermissionDenied {
        path: "p".into(),
        source: "s".into(),
    };
    let unauthenticated = object_store::Error::Unauthenticated {
        path: "p".into(),
        source: "s".into(),
    };
    let generic = |source: &'static str| object_store::Error::Generic {
        store,
        source: source.into(),
    };
    let io = || std::io::Error::other("s");
    let path = || "p".to_string();
    let cases = [
        (object_store_error("u", &denied), Reason::AccessDenied),
        (
            object_store_error("u", &unauthenticated),
            Reason::CredentialsUnavailable,
        ),
        (
            object_store_error("u", &generic("ExpiredToken")),
            Reason::ExpiredToken,
        ),
        (
            object_store_error("u", &generic("connection reset")),
            Reason::ObjectStore,
        ),
        (
            ManifestSourceError::DirectoryReadError {
                path: path(),
                source: io(),
            },
            Reason::Filesystem,
        ),
        (
            ManifestSourceError::FileError {
                path: path(),
                source: io(),
            },
            Reason::Filesystem,
        ),
        (
            ManifestSourceError::InvalidUrl(path()),
            Reason::InvalidLocation,
        ),
        (
            ManifestSourceError::UnsupportedScheme(path()),
            Reason::InvalidLocation,
        ),
        (
            ManifestSourceError::ParseError {
                keyspace: path(),
                reason: path(),
            },
            Reason::Other,
        ),
        (
            ManifestSourceError::KeyspaceMismatch {
                filename: path(),
                keyspace: path(),
            },
            Reason::Other,
        ),
        (
            String::from_utf8(vec![0xff]).unwrap_err().into(),
            Reason::Other,
        ),
    ];
    for (error, reason) in cases {
        assert_eq!(error.metric_reason(), reason, "{error}");
    }
}

#[tokio::test]
async fn an_s3_path_that_names_no_bucket_is_an_invalid_location() {
    for url in ["s3://", "s3:///manifests", "s3://bad host/manifests"] {
        let err = ManifestSource::new(url.to_string())
            .fetch_all()
            .await
            .unwrap_err();
        let reason = err.metric_reason();
        assert_eq!(
            reason,
            ManifestFetchFailureReason::InvalidLocation,
            "{url}: {err}"
        );
    }
}

#[tokio::test]
async fn test_s3_manifests_without_an_etag_are_fetched_every_time() {
    use std::sync::atomic::Ordering;

    let store = Arc::new(relisted_store::RelistedStore::new(Utc::now()));
    *store.etag.lock().unwrap() = None;
    store
        .put(
            &ObjPath::from("manifests/users.json"),
            PutPayload::from_bytes(make_manifest_json("users").into()),
        )
        .await
        .unwrap();
    let mut source = S3ManifestSource::new("s3://bucket/manifests/");
    source.set_object_store(store.clone());

    for fetches in 1..=2 {
        let set = source.fetch_all().await.unwrap();
        assert_eq!(set.manifests.len(), 1);
        assert_eq!(store.gets.load(Ordering::SeqCst), fetches);
        assert_eq!(source.cache_size(), 0);
    }
}

#[tokio::test]
async fn test_s3_objects_that_name_no_keyspace_are_skipped() {
    let store = Arc::new(InMemory::new());
    for key in ["users.json", "users.json.bak", "README", ".json"] {
        let body = PutPayload::from_bytes(make_manifest_json("users").into());
        let path = ObjPath::from(format!("manifests/{key}"));
        store.put(&path, body).await.unwrap();
    }
    let mut source = S3ManifestSource::new("s3://bucket/manifests/");
    source.set_object_store(store);

    let set = source.fetch_all().await.unwrap();
    assert_eq!(set.manifests.len(), 1);
    assert_eq!(set.manifests[0].keyspace, "users");
    assert!(set.invalid.is_empty(), "{:?}", set.invalid);
    assert_eq!(set.modified.keys().collect::<Vec<_>>(), ["users"]);
}

#[tokio::test]
async fn test_s3_bad_urls_are_errors() {
    let mut source = S3ManifestSource::new("not a url");
    let result = source.fetch_all().await;
    assert!(
        matches!(result, Err(ManifestSourceError::InvalidUrl(_))),
        "{result:?}"
    );

    // An empty path segment is a valid URL but not a valid object path.
    let url = "s3://bucket/a//b";
    let own_client = S3ManifestSource::new(url);
    let mut shared_client = S3ManifestSource::new(url);
    shared_client.set_object_store(Arc::new(InMemory::new()));
    for mut source in [own_client, shared_client] {
        let err = source.fetch_all().await.unwrap_err();
        assert!(err.hint().is_none());
        let ManifestSourceError::ObjectStoreError {
            url: reported,
            error,
            ..
        } = err
        else {
            panic!("{err:?}");
        };
        assert_eq!(reported, url);
        assert!(error.contains("empty path segment"), "{error}");
    }
}

/// A stalled filesystem must not hold up the runtime, which has only this
/// thread and also answers liveness probes. Opening a named pipe stalls until
/// it has a writer.
#[tokio::test]
async fn test_a_stalled_manifest_read_does_not_hold_up_the_runtime() {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    let dir = TempDir::new().unwrap();
    let pipe = dir.path().join("users.json");
    let made = std::process::Command::new("mkfifo").arg(&pipe).status();
    assert!(made.unwrap().success());

    // Another thread writes the manifest, in the end also when the runtime is
    // stuck, and gives up when nothing reads it, so that the test fails instead
    // of hanging.
    let (running_tx, running_rx) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        let patience = std::time::Duration::from_secs(10);
        let runtime_went_on = running_rx.recv_timeout(patience).is_ok();
        // Without `O_NONBLOCK`, this open would wait for a reader forever.
        let mut options = fs::OpenOptions::new();
        options.write(true).custom_flags(libc::O_NONBLOCK);
        let deadline = std::time::Instant::now() + patience;
        let mut writer = loop {
            match options.open(&pipe) {
                Ok(writer) => break writer,
                Err(e) if e.raw_os_error() == Some(libc::ENXIO) => {
                    assert!(std::time::Instant::now() < deadline, "nothing reads it");
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                Err(e) => panic!("{e}"),
            }
        };
        writer
            .write_all(make_manifest_json("users").as_bytes())
            .unwrap();
        runtime_went_on
    });
    let mut source = FilesystemManifestSource::new(dir.path());
    let (fetched, ()) = tokio::join!(biased; source.fetch_all(), async {
        running_tx.send(()).unwrap();
    });
    assert!(writer.join().unwrap(), "the read held up the runtime");
    let fetched = fetched.unwrap();
    assert_eq!(fetched.manifests.len(), 1, "{fetched:?}");
    assert_eq!(fetched.manifests[0].keyspace, "users");
}

#[tokio::test]
async fn test_a_panic_while_reading_manifests_is_an_error() {
    let source = FilesystemManifestSource::new("/manifests");
    let err = source.fetch_with(|_| panic!("boom")).await.unwrap_err();
    let ManifestSourceError::FileError { path, source } = err else {
        panic!("{err:?}");
    };
    assert_eq!(path, "/manifests");
    let message = source.to_string();
    assert!(
        message.starts_with("blocking manifest fetch task failed"),
        "{message}"
    );
}
