//! Integration tests for brr-valkey-loader using testcontainers.
//!
//! These tests require a running Docker daemon. They are automatically skipped
//! when Docker is not available (e.g. in CI environments without Docker or
//! development machines without the Docker socket).

use brr_testgen::{generate_test_data, TestDataConfig};
use brr_valkey_loader::{load_manifest_to_valkey, LoadConfig};
use redis::Commands;
use tempfile::TempDir;
use testcontainers_modules::redis::REDIS_PORT;
use testcontainers_modules::testcontainers::core::WaitFor;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::GenericImage;

/// Redis image pulled from ECR Public to avoid Docker Hub rate limits in CI.
fn redis_image() -> GenericImage {
    GenericImage::new("public.ecr.aws/docker/library/redis", "7")
        .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"))
}

/// Returns true if Docker is available (the socket exists and is usable).
fn docker_available() -> bool {
    std::path::Path::new("/var/run/docker.sock").exists()
}

/// Start a testcontainer with retries to handle transient Docker pull failures
/// ("bytes remaining on stream" errors).
async fn start_with_retry<I, F>(
    image_fn: F,
    max_retries: u32,
) -> Result<
    testcontainers_modules::testcontainers::ContainerAsync<I>,
    testcontainers_modules::testcontainers::TestcontainersError,
>
where
    I: testcontainers_modules::testcontainers::Image,
    F: Fn() -> I,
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
                    tokio::time::sleep(std::time::Duration::from_secs(2u64.pow(attempt))).await;
                }
                last_err = Some(e);
            }
        }
    }
    Err(last_err.unwrap())
}

/// Start a Redis container, or return None if Docker is unavailable.
async fn start_redis(
) -> Option<testcontainers_modules::testcontainers::ContainerAsync<GenericImage>> {
    if !docker_available() {
        eprintln!("SKIPPED: Docker not available (no /var/run/docker.sock)");
        return None;
    }
    Some(start_with_retry(redis_image, 3).await.unwrap())
}

/// Test loading generated test data into a Redis container.
#[tokio::test]
async fn test_load_manifest_to_valkey() {
    // Start Redis container (skip if Docker unavailable)
    let Some(redis_container) = start_redis().await else {
        return;
    };
    let host = redis_container.get_host().await.unwrap();
    let port = redis_container
        .get_host_port_ipv4(REDIS_PORT)
        .await
        .unwrap();
    let redis_url = format!("redis://{}:{}", host, port);

    // Generate test data
    let temp_dir = TempDir::new().unwrap();
    let config = TestDataConfig {
        keyspace: "test".to_string(),
        num_keys: 50,
        num_slot_groups: 1,
        seed: 12345,
        ..Default::default()
    };

    let generated = generate_test_data(temp_dir.path(), &config).unwrap();
    assert!(!generated.expected_data.is_empty());

    // Load data into Valkey
    let load_config = LoadConfig {
        batch_size: 100,
        show_progress: false,
        concurrency: 1,
    };

    let result = load_manifest_to_valkey(&generated.manifest, &redis_url, 0, &load_config).unwrap();

    // Verify load result
    assert_eq!(result.keys_loaded, generated.expected_data.len() as u64);
    assert!(result.bytes_loaded > 0);

    // Verify data in Redis matches expected data
    let client = redis::Client::open(redis_url.as_str()).unwrap();
    let mut conn = client.get_connection().unwrap();
    for (key, expected_value) in &generated.expected_data {
        let actual_value: Vec<u8> = conn.get(key).unwrap();
        assert_eq!(
            &actual_value, expected_value,
            "Value mismatch for key '{}'",
            key
        );
    }

    // Verify key count in Valkey
    let db_size: u64 = redis::cmd("DBSIZE").query(&mut conn).unwrap();
    assert_eq!(db_size, generated.expected_data.len() as u64);
}

/// Test loading multiple shards.
#[tokio::test]
async fn test_load_multiple_shards() {
    let Some(redis_container) = start_redis().await else {
        return;
    };
    let host = redis_container.get_host().await.unwrap();
    let port = redis_container
        .get_host_port_ipv4(REDIS_PORT)
        .await
        .unwrap();
    let redis_url = format!("redis://{}:{}", host, port);

    // Generate test data with multiple shards
    let temp_dir = TempDir::new().unwrap();
    let config = TestDataConfig {
        keyspace: "multi".to_string(),
        num_keys: 20,
        num_slot_groups: 2,
        seed: 54321,
        ..Default::default()
    };

    let generated = generate_test_data(temp_dir.path(), &config).unwrap();

    // Load
    let load_config = LoadConfig {
        batch_size: 50,
        show_progress: false,
        concurrency: 2,
    };

    let result = load_manifest_to_valkey(&generated.manifest, &redis_url, 0, &load_config).unwrap();

    // Should have loaded keys from both shards
    assert!(result.keys_loaded > 0);
    assert_eq!(result.keys_loaded, generated.expected_data.len() as u64);

    // Verify some keys
    let client = redis::Client::open(redis_url.as_str()).unwrap();
    let mut conn = client.get_connection().unwrap();
    let sample_keys: Vec<_> = generated.expected_data.keys().take(5).collect();
    for key in sample_keys {
        let expected = generated.expected_data.get(key).unwrap();
        let actual: Vec<u8> = conn.get(key).unwrap();
        assert_eq!(&actual, expected);
    }
}

/// Test loading data with different configurations.
#[tokio::test]
async fn test_load_with_different_version() {
    let Some(redis_container) = start_redis().await else {
        return;
    };
    let host = redis_container.get_host().await.unwrap();
    let port = redis_container
        .get_host_port_ipv4(REDIS_PORT)
        .await
        .unwrap();
    let redis_url = format!("redis://{}:{}", host, port);

    // Generate test data with custom version
    let temp_dir = TempDir::new().unwrap();
    let config = TestDataConfig {
        keyspace: "version_test".to_string(),
        num_keys: 30,
        num_slot_groups: 1,
        version: "2024-01-15T10:30:00Z".to_string(),
        seed: 99999,
        ..Default::default()
    };

    let generated = generate_test_data(temp_dir.path(), &config).unwrap();

    // Verify manifest version is set correctly
    assert_eq!(generated.manifest.version, "2024-01-15T10:30:00Z");

    // Load
    let load_config = LoadConfig {
        batch_size: 100,
        show_progress: false,
        concurrency: 1,
    };

    let result = load_manifest_to_valkey(&generated.manifest, &redis_url, 0, &load_config).unwrap();

    assert_eq!(result.keys_loaded, generated.expected_data.len() as u64);

    // Verify data is correct
    let client = redis::Client::open(redis_url.as_str()).unwrap();
    let mut conn = client.get_connection().unwrap();
    for (key, expected_value) in &generated.expected_data {
        let actual_value: Vec<u8> = conn.get(key).unwrap();
        assert_eq!(&actual_value, expected_value);
    }
}

/// Test batch size configuration.
#[tokio::test]
async fn test_batch_sizes() {
    let Some(redis_container) = start_redis().await else {
        return;
    };
    let host = redis_container.get_host().await.unwrap();
    let port = redis_container
        .get_host_port_ipv4(REDIS_PORT)
        .await
        .unwrap();
    let redis_url = format!("redis://{}:{}", host, port);

    // Generate test data
    let temp_dir = TempDir::new().unwrap();
    let config = TestDataConfig {
        keyspace: "batch".to_string(),
        num_keys: 100,
        num_slot_groups: 1,
        seed: 11111,
        ..Default::default()
    };

    let generated = generate_test_data(temp_dir.path(), &config).unwrap();

    // Test with very small batch size
    let load_config = LoadConfig {
        batch_size: 10, // Small batch size
        show_progress: false,
        concurrency: 1,
    };

    let result = load_manifest_to_valkey(&generated.manifest, &redis_url, 0, &load_config).unwrap();
    assert_eq!(result.keys_loaded, generated.expected_data.len() as u64);

    // Verify data is correct
    let client = redis::Client::open(redis_url.as_str()).unwrap();
    let mut conn = client.get_connection().unwrap();
    let sample_keys: Vec<_> = generated.expected_data.keys().take(10).collect();
    for key in sample_keys {
        let expected = generated.expected_data.get(key).unwrap();
        let actual: Vec<u8> = conn.get(key).unwrap();
        assert_eq!(&actual, expected);
    }
}
