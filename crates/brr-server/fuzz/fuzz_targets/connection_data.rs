//! Connection-level fuzz target against a *populated* coordinator.
//!
//! Same harness as the `connection` target (real `handle_connection_uring`
//! over a compio loopback socket, fuzzer-chosen `ServerState` config — see
//! `connection_shared.rs`), but the coordinator hosts two small real
//! keyspaces, so data commands stop early-outing on keyspace miss and the
//! full command surface executes: GET/MGET/EXISTS hits and misses through the
//! engine read path, and SCAN with its glob matching, prefix pruning,
//! multi-keyspace iteration, and client-visible cursor composition — the
//! layer that wraps the engine cursor fuzzed by brr-sstdb's `scan_cursor`
//! target, with the same livelock/skip blast radius one level up.
//!
//! Fixture layout (deterministic, provisioned once per harness thread):
//! keyspace `d` with storage keys `k00`..`k31`, keyspace `e` with `k00`..
//! `k07`. Clients address them as `d:k00` etc.; the dictionary carries those
//! tokens plus glob metacharacters so the fuzzer can build hitting commands
//! and MATCH patterns.
//!
//! Run with:
//!   cd crates/brr-server && cargo fuzz run connection_data

#![no_main]

use std::sync::Arc;

use brr_storage::manifest::VersionedFileSet;
use brr_storage::{Coordinator, FileInfo, Sha256Digest};
use libfuzzer_sys::fuzz_target;
use sha2::Digest;

#[path = "connection_shared.rs"]
mod connection_shared;
use connection_shared::{ConnInput, Harness};

/// Keyspaces provisioned into the coordinator: (name, key count). Two spaces
/// so multi-keyspace SCAN iteration and keyspace-pinned MATCH pruning both
/// have something to do; small enough that full scans stay cheap.
const KEYSPACES: &[(&str, usize)] = &[("d", 32), ("e", 8)];

/// Write fixture SSTs and publish them as ready keyspace stores. Runs before
/// the compio runtime exists, so it drives the async store update with its
/// own throwaway Tokio runtime (mirroring the server_handler bench setup).
fn provision(coordinator: &Arc<Coordinator>) {
    // Fixtures and the coordinator CAS both live under per-harness tempdirs
    // kept for the process lifetime — fuzz workers are separate processes, so
    // each gets an isolated store (see `data_dir()`). Prefixed so leaked dirs
    // from local runs are identifiable and sweepable.
    let fixtures = tempfile::Builder::new()
        .prefix("brr-fuzz-connection-data-fixtures-")
        .tempdir()
        .expect("create fixture dir")
        .keep();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build provisioning runtime");
    runtime.block_on(async {
        for &(keyspace, key_count) in KEYSPACES {
            let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..key_count)
                .map(|i| {
                    (
                        format!("k{i:02}").into_bytes(),
                        format!("value-{keyspace}-{i:02}").into_bytes(),
                    )
                })
                .collect();
            let sst_path = fixtures.join(format!("{keyspace}.sst"));
            let sst =
                brr_testutil::sst::create_sst_file(&sst_path, entries).expect("write fixture SST");
            let content = std::fs::read(&sst).expect("read fixture SST back");
            let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(&content));
            let abs = std::fs::canonicalize(&sst).expect("canonicalize fixture path");
            let url = format!("file://{}", abs.display());
            let info = FileInfo::with_digest(&url, checksum, content.len() as u64)
                .expect("build FileInfo");
            let fileset = VersionedFileSet::single_group("v1".to_string(), vec![info]);
            let store = coordinator.create_ready_store(keyspace.to_string());
            store
                .update(&fileset, brr_storage::keyspace_store::DownloadMode::Startup)
                .await
                .expect("publish fixture keyspace");
        }
    });
}

/// Fresh CAS root per harness thread: nightly runs one fuzz process per core
/// over a shared corpus, and concurrent processes must not share a content
/// store (the staging path is not designed for cross-process races).
fn data_dir() -> std::path::PathBuf {
    tempfile::Builder::new()
        .prefix("brr-fuzz-connection-data-cas-")
        .tempdir()
        .expect("create data dir")
        .keep()
}

thread_local! {
    static HARNESS: Harness = Harness::new(data_dir(), provision);
}

fuzz_target!(|data: &[u8]| {
    let Some(input) = ConnInput::parse(data) else {
        return;
    };
    HARNESS.with(|h| h.run(&input));
});
