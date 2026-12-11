//! Loader/worker concurrency: snapshot updates racing in-flight reads.
//!
//! Production's steady state is data-plane workers serving GETs while the
//! reconciler applies the next snapshot version to the same store. Every
//! other test in this suite runs the two sides sequentially (update, then
//! query), so a race between `update()`'s snapshot publication and the read
//! path would survive them all — and would also be invisible to the TSan CI
//! leg, which only reports races on interleavings that actually execute
//! (see `docs/development/tsan.md`). This test makes the overlap real:
//! reader tasks hammer the published engine snapshot from multiple runtime
//! worker threads while the same `KeyspaceStore` applies successive
//! versions.
//!
//! Values are version-tagged and deterministic, so every read can be
//! checked for coherence: a returned value must byte-for-byte match one
//! published version's value for that key. A torn read (bytes from two
//! versions) or a stale-index read (key routed to the wrong file) matches
//! nothing. Each reader also asserts the version it observes never moves
//! backward: publications are sequential, so once vN is visible no read may
//! return vN-1.

use crate::keyspace_store::{DownloadMode, KeyspaceStore};
use crate::manifest::{FileInfo, Sha256Digest, VersionedFileSet};
use crate::testutil::tokio_get;
use sha2::Digest;
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tempfile::TempDir;

const NUM_KEYS: usize = 30;
const NUM_VERSIONS: usize = 8;
const NUM_READERS: usize = 4;

fn key(i: usize) -> String {
    format!("k{i:03}")
}

/// For each key: the (version, value) pair every published version would
/// produce, in publication order.
type ExpectedValues = HashMap<String, Vec<(String, Vec<u8>)>>;

/// Deterministic version-tagged value: coherent reads match exactly one
/// version, torn reads match none. Padded so values span multiple SST
/// data-block entries rather than degenerating to a few bytes.
fn value_for(version: &str, key: &str) -> Vec<u8> {
    format!("{version}:{key}:").repeat(8).into_bytes()
}

/// Build one single-file `VersionedFileSet` where every key's value is
/// tagged with `version`.
fn fileset_for_version(output_dir: &Path, version: &str) -> VersionedFileSet {
    std::fs::create_dir_all(output_dir).unwrap();
    let sst_path = output_dir.join(format!("data_{version}.sst"));

    let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..NUM_KEYS)
        .map(|i| {
            let k = key(i);
            let v = value_for(version, &k);
            (k.into_bytes(), v)
        })
        .collect();
    let sst = brr_testutil::sst::create_sst_file(&sst_path, entries).unwrap();

    let content = std::fs::read(&sst).unwrap();
    let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(&content));
    let url = format!("file://{}", std::fs::canonicalize(&sst).unwrap().display());
    let info = FileInfo::with_digest(&url, checksum, content.len() as u64).unwrap();

    VersionedFileSet::single_group(version.to_string(), vec![info])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_updates_race_concurrent_reads() {
    let tmp = TempDir::new().unwrap();
    let source_dir = TempDir::new().unwrap();

    let versions: Vec<String> = (1..=NUM_VERSIONS).map(|n| format!("v{n:02}")).collect();
    let filesets: Vec<VersionedFileSet> = versions
        .iter()
        .map(|v| fileset_for_version(&source_dir.path().join(v), v))
        .collect();

    // Value → version lookup for coherence checks: for each key, the set of
    // byte strings any published version would produce.
    let expected: Arc<ExpectedValues> = Arc::new(
        (0..NUM_KEYS)
            .map(|i| {
                let k = key(i);
                let per_version = versions
                    .iter()
                    .map(|v| (v.clone(), value_for(v, &k)))
                    .collect();
                (k, per_version)
            })
            .collect(),
    );

    let store = Arc::new(KeyspaceStore::new("race_ns".to_string(), tmp.path()));

    // Publish v01 before spawning readers so every read finds data.
    store
        .update(&filesets[0], DownloadMode::Startup)
        .await
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    // Total completed key sweeps across all readers. The updater uses it as
    // a barrier between publications, which is what makes the overlap
    // deterministic instead of a scheduling accident: every version
    // transition is bracketed by full concurrent sweeps, on fast native
    // runs and slow sanitized ones alike.
    let sweeps = Arc::new(AtomicU64::new(0));
    let readers: Vec<_> = (0..NUM_READERS)
        .map(|reader_id| {
            let store = Arc::clone(&store);
            let stop = Arc::clone(&stop);
            let expected = Arc::clone(&expected);
            let sweeps = Arc::clone(&sweeps);
            tokio::spawn(async move {
                // Highest version index this reader has observed; reads must
                // never regress below it.
                let mut floor = 0usize;
                while !stop.load(Ordering::Acquire) {
                    for i in 0..NUM_KEYS {
                        let k = key(i);
                        let got = tokio_get(&store, k.as_bytes())
                            .await
                            .unwrap_or_else(|e| {
                                panic!("reader {reader_id}: get({k}) failed mid-update: {e}")
                            })
                            .unwrap_or_else(|| {
                                panic!("reader {reader_id}: {k} missing — every version has it")
                            });
                        let observed = expected[&k]
                            .iter()
                            .position(|(_, v)| v.as_slice() == got.as_ref())
                            .unwrap_or_else(|| {
                                panic!(
                                    "reader {reader_id}: {k} returned bytes matching no \
                                     published version (torn or cross-version read): {got:?}"
                                )
                            });
                        assert!(
                            observed >= floor,
                            "reader {reader_id}: {k} regressed from version index {floor} \
                             to {observed} — publication order violated"
                        );
                        floor = floor.max(observed);
                    }
                    sweeps.fetch_add(1, Ordering::AcqRel);
                }
            })
        })
        .collect();

    // The loader side: publish the remaining versions while the readers
    // sweep, in the same steady-state mode the reconciler uses when serving
    // traffic. Between publications, wait for NUM_READERS additional sweep
    // completions (from any subset of readers) so every transition races
    // live reads by construction instead of by scheduling accident.
    //
    // The wait must not outlive the readers: a systematic coherence failure
    // panics all four, freezing the counter. Bail out so the joins below
    // surface their panics instead of spinning forever; the deadline
    // backstops a reader wedged inside `tokio_get` (libtest has no per-test
    // timeout). Generous because sanitized runs are 5-15x slower.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    'publish: for fileset in &filesets[1..] {
        let barrier = sweeps.load(Ordering::Acquire) + NUM_READERS as u64;
        store
            .update(fileset, DownloadMode::SteadyState)
            .await
            .unwrap_or_else(|e| panic!("update to {} failed: {e}", fileset.version));
        while sweeps.load(Ordering::Acquire) < barrier {
            if readers.iter().all(tokio::task::JoinHandle::is_finished) {
                break 'publish;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "readers stopped sweeping (wedged read path?) — barrier not reached"
            );
            tokio::task::yield_now().await;
        }
    }

    stop.store(true, Ordering::Release);
    for reader in readers {
        // Re-raise a reader's own panic (coherence violation, failed get)
        // rather than masking it behind a generic JoinError message.
        if let Err(join_error) = reader.await {
            std::panic::resume_unwind(join_error.into_panic());
        }
    }

    // Steady state after the churn: the final version serves every key.
    assert_eq!(
        store.current_version(),
        Some(versions.last().unwrap().clone())
    );
    for i in 0..NUM_KEYS {
        let k = key(i);
        let got = tokio_get(&store, k.as_bytes()).await.unwrap().unwrap();
        assert_eq!(
            got.as_ref(),
            value_for(versions.last().unwrap(), &k).as_slice(),
            "final read of {k} must serve the last published version"
        );
    }
}
