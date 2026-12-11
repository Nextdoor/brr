use assert_cmd::prelude::*;
use predicates::prelude::*;
use std::process::Command;
use tempfile::NamedTempFile;

fn write_manifest(contents: &str) -> NamedTempFile {
    let file = NamedTempFile::new().expect("temp manifest");
    std::fs::write(file.path(), contents).expect("write manifest");
    file
}

fn empty_manifest_json() -> &'static str {
    r#"{
        "keyspace": "users",
        "version": "2024-01-15T10:00:00Z",
        "num_slot_groups": 1,
        "slot_groups": [
            {
                "start_slot": 0,
                "end_slot": 16383,
                "base": []
            }
        ]
    }"#
}

#[test]
fn cli_requires_manifest_argument() {
    let mut cmd = Command::cargo_bin("brr-valkey-loader").expect("binary exists");

    cmd.assert()
        .failure()
        .stderr(predicate::str::contains("--manifest <MANIFEST>"));
}

#[test]
fn cli_rejects_invalid_batch_size() {
    let manifest = write_manifest(empty_manifest_json());
    let mut cmd = Command::cargo_bin("brr-valkey-loader").expect("binary exists");

    cmd.args([
        "--manifest",
        manifest.path().to_str().expect("path str"),
        "--batch-size",
        "not-a-number",
    ])
    .assert()
    .failure()
    .stderr(predicate::str::contains("invalid value 'not-a-number'"));
}

#[test]
fn cli_fails_when_manifest_file_is_missing() {
    let mut cmd = Command::cargo_bin("brr-valkey-loader").expect("binary exists");

    cmd.args(["--manifest", "/tmp/definitely/missing/manifest.json"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("Failed to read manifest"));
}

#[test]
fn cli_fails_when_manifest_is_invalid_json() {
    let manifest = write_manifest("this is not json");
    let mut cmd = Command::cargo_bin("brr-valkey-loader").expect("binary exists");

    cmd.args(["--manifest", manifest.path().to_str().expect("path str")])
        .assert()
        .failure()
        .stderr(predicate::str::contains("Failed to parse manifest"));
}

#[test]
fn cli_succeeds_with_empty_manifest_and_prints_summary() {
    let manifest = write_manifest(empty_manifest_json());
    let mut cmd = Command::cargo_bin("brr-valkey-loader").expect("binary exists");

    cmd.args([
        "--manifest",
        manifest.path().to_str().expect("path str"),
        "--valkey-url",
        "redis://127.0.0.1:1",
        "--concurrency",
        "0",
    ])
    .assert()
    .success()
    .stdout(predicate::str::contains("=== Load Summary ==="))
    .stdout(predicate::str::contains("Total keys:    0"));
}

#[test]
fn cli_flush_flag_attempts_connection_and_fails_without_valkey() {
    let manifest = write_manifest(empty_manifest_json());
    let mut cmd = Command::cargo_bin("brr-valkey-loader").expect("binary exists");

    cmd.args([
        "--manifest",
        manifest.path().to_str().expect("path str"),
        "--valkey-url",
        "redis://127.0.0.1:1",
        "--flush",
    ])
    .assert()
    .failure()
    .stderr(predicate::str::contains("Failed to connect to Valkey"));
}

#[test]
fn cli_measure_memory_attempts_connection_and_fails_without_valkey() {
    let manifest = write_manifest(empty_manifest_json());
    let mut cmd = Command::cargo_bin("brr-valkey-loader").expect("binary exists");

    cmd.args([
        "--manifest",
        manifest.path().to_str().expect("path str"),
        "--valkey-url",
        "redis://127.0.0.1:1",
        "--measure-memory",
    ])
    .assert()
    .failure()
    .stderr(predicate::str::contains("Failed to connect to Valkey"));
}
