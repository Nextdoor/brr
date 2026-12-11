//! Tests for the manifest processing pipeline.

use crate::coordinator::ManifestSource;
use crate::testutil::make_manifest_json;
use std::fs;
use tempfile::TempDir;

#[tokio::test]
async fn test_manifest_source_basic() {
    let temp_dir = TempDir::new().unwrap();

    // Create manifest files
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

    let mut source = ManifestSource::new(temp_dir.path().to_string_lossy().to_string());
    let manifests = source.fetch_all().await.unwrap().manifests;

    assert_eq!(manifests.len(), 2);
    // Sorted alphabetically
    assert_eq!(manifests[0].keyspace, "products");
    assert_eq!(manifests[1].keyspace, "users");
}
