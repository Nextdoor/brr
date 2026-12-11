use brr_server::self_identity::{IdentitySource, BRR_POD_NAME_ENV};
use brr_testgen::{generate_test_data, TestDataConfig};
use tempfile::TempDir;

static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn env_lock() -> std::sync::MutexGuard<'static, ()> {
    ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn write_in_place_test_data(temp: &TempDir, keyspace: &str, seed: u64) -> std::path::PathBuf {
    let test_data_dir = temp.path().join("testdata");
    let td_config = TestDataConfig {
        keyspace: keyspace.to_string(),
        num_keys: 5,
        seed,
        ..Default::default()
    };
    generate_test_data(&test_data_dir, &td_config).unwrap();
    test_data_dir.join("manifests")
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn test_setup_in_place_ignores_brr_pod_name_outside_k8s() {
    let _guard = env_lock();
    std::env::set_var(BRR_POD_NAME_ENV, "brr-inplace-0");

    let temp = TempDir::new().unwrap();
    let manifests_dir = write_in_place_test_data(&temp, "identity_env", 404);
    let args: Vec<String> = vec![
        manifests_dir.display().to_string(),
        "--bind".into(),
        "127.0.0.1:0".into(),
    ];

    let setup = brr_server::startup::setup_in_place(&args).await.unwrap();
    assert!(setup.self_identity.hostname.is_none());
    assert_eq!(setup.self_identity.source, IdentitySource::Unset);

    std::env::remove_var(BRR_POD_NAME_ENV);
}
