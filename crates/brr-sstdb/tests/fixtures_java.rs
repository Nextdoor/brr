//! Java-produced fixture tests: verify brr-sstfile reads SST files written by
//! rocksdbjni (the Java/Scala RocksDB bindings).
//!
//! Each fixture is an SST file + a JSON manifest listing expected key→value pairs.
//! Generate fixtures with: `cd producer-scala && sbt "runMain com.brr.producer.FixtureGenerator"`

use brr_sstdb::ReadOnlySstStore;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Expected results for a fixture SST (same schema as fixtures.rs).
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct FixtureManifest {
    description: String,
    entries: BTreeMap<String, Option<String>>,
}

fn fixtures_java_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures-java")
}

fn hex_decode(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

async fn verify_fixture(name: &str) {
    let dir = fixtures_java_dir();
    let sst_path = dir.join(format!("{name}.sst"));
    let json_path = dir.join(format!("{name}.json"));

    assert!(
        sst_path.exists(),
        "Java fixture SST missing: {sst_path:?} (run: cd producer-scala && sbt \"runMain com.brr.producer.FixtureGenerator\")"
    );

    let manifest: FixtureManifest =
        serde_json::from_str(&std::fs::read_to_string(&json_path).unwrap()).unwrap();

    let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
        .await
        .unwrap();

    for (hex_key, expected_hex_value) in &manifest.entries {
        let key = hex_decode(hex_key);
        let result = store.get(&key).await.unwrap();
        let expected = expected_hex_value.as_ref().map(|v| hex_decode(v));
        assert_eq!(
            result.as_deref(),
            expected.as_deref(),
            "[{name}] mismatch for key {:?}",
            String::from_utf8_lossy(&key)
        );
    }
}

#[test]
fn fixture_java_v5_none() {
    brr_testutil::uring::start(verify_fixture("java_v5_none"));
}

#[test]
fn fixture_java_v5_snappy() {
    brr_testutil::uring::start(verify_fixture("java_v5_snappy"));
}

#[test]
fn fixture_java_v5_lz4() {
    brr_testutil::uring::start(verify_fixture("java_v5_lz4"));
}

#[test]
fn fixture_java_v5_zstd() {
    brr_testutil::uring::start(verify_fixture("java_v5_zstd"));
}
