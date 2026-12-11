//! Fuzz target for the point-lookup path of the snapshot store, exercised
//! through the block cache.
//!
//! Each iteration materializes a small real store (sharded, non-overlapping
//! snapshot SST files via the same `SstFileWriter` production tooling uses),
//! opens it **with an `SstCache`** and a running background insert core, then
//! drives `get` / `multi_get` / `exists` / `scan` against a key set it knows
//! exactly. Because the harness wrote every key/value itself, it can use the
//! strongest possible oracle — the precise expected value for every lookup —
//! rather than the weaker "doesn't crash" contract:
//!
//! 1. **Point-lookup correctness.** `get(k)` returns the exact stored value for
//!    a present key and `None` for an absent one; `exists(k)` agrees with
//!    `get(k).is_some()`.
//! 2. **Cache transparency.** A second lookup pass (after the background core
//!    has had a chance to populate the cache) must return byte-identical
//!    results. The cache must never change what a lookup returns — a corrupt
//!    or mis-keyed cache entry would surface here as a wrong value on the warm
//!    pass but not the cold one.
//! 3. **`multi_get` consistency.** A batched lookup returns the same per-key
//!    answers as the individual `get`s, in order.
//! 4. **No phantoms in range scan.** Every `(key, value)` a range `scan`
//!    returns is a real stored pair (correct value, no invented keys), and it
//!    never returns more than the store holds.
//! 5. **Hostile keys.** Arbitrary probe keys — including empty and
//!    over-/under-length ones — never panic, only return `None`.
//! 6. **Budget rejection.** A cache whose budget cannot even cover the store's
//!    fixed metadata overhead must be refused at open (a slice of inputs pins
//!    this path).
//!
//! Opening with a live cache is what sets this target apart from `scan_cursor`
//! (which passes no cache): it drives the cache miss → background insert →
//! warm hit cycle and the store's overhead reservation, the block-cache code
//! that point lookups depend on and that no other target reaches.
//!
//! The input is parsed by hand (no `Arbitrary` derive — see the connection
//! target for why): a 4-byte header whose last byte is an explicit key count,
//! then that many 3-byte key records, then 2-byte probe keys from whatever
//! remains. The explicit count (rather than a single greedy key loop) is what
//! lets small inputs reach the probe path — otherwise the key loop consumes
//! the whole tail and a probe only appears when the key cap is hit.
//!
//! Run with:
//!   cd crates/brr-sstdb && cargo fuzz run get_path

#![no_main]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use brr_sstdb::{EntrySizeLimits, ReadOnlySstStore, SstCache, TokioStoreHandle};
use brr_sstfile::MmapReclaimer;
use brr_testutil::sst::SstBuilder;
use libfuzzer_sys::fuzz_target;
use rocksdb::{BlockBasedOptions, DBCompressionType, Options};

/// Bounds per-iteration work: at most this many distinct keys per store.
const MAX_KEYS: usize = 48;

/// Cap on probe lookups per iteration, keeping the run bounded.
const MAX_PROBES: usize = 64;

/// A block-cache budget that comfortably exceeds any store this harness builds,
/// so the overhead reservation always succeeds and the cache stays active.
const CACHE_BUDGET: u64 = 64 << 20;

/// How many cooperative yields to give the background insert core between the
/// cold and warm lookup passes. The core drains its channel and runs moka
/// maintenance in one loop iteration before awaiting again, so a handful of
/// yields lets a current-thread runtime hand it a turn. Best-effort: a missed
/// turn only costs a warm-pass cache hit (coverage), never correctness.
const CORE_YIELDS: usize = 16;

struct Plan {
    block_size: usize,
    shards: usize,
    verify_checksums: bool,
    enable_mmap: bool,
    /// Probe the open-time budget rejection instead of doing lookups.
    budget_probe: bool,
    /// key → value-length selector.
    keys: BTreeMap<[u8; 2], u8>,
    /// Arbitrary probe keys (2 bytes each), classified against `keys`.
    probes: Vec<[u8; 2]>,
}

/// Layout: `[flags, block_sel, shard_sel, key_count]`, then `key_count` 3-byte
/// records `[key_hi, key_lo, len_sel]` (later records win on duplicate keys),
/// then 2-byte probe keys from whatever remains.
fn parse(data: &[u8]) -> Option<Plan> {
    if data.len() < 4 {
        return None;
    }
    let flags = data[0];
    let verify_checksums = flags & 1 == 0; // mostly true
    let enable_mmap = flags & 2 != 0;
    // Rare on purpose: most inputs exercise lookups, a trickle pins the
    // open-time budget rejection.
    let budget_probe = flags >> 4 == 0xF;
    // 512..2048: a few dozen entries span multiple blocks, so lookups cross
    // block boundaries and resolve through several index entries.
    let block_size = 512usize << (data[1] % 3);
    let shards = 1 + (data[2] as usize & 1);
    // Explicit key count so the remaining bytes are unambiguously probes: a
    // greedy key loop would swallow the whole tail and never leave a probe.
    let want_keys = 1 + data[3] as usize % MAX_KEYS;

    let mut rest = &data[4..];
    let mut keys = BTreeMap::new();
    while rest.len() >= 3 && keys.len() < want_keys {
        keys.insert([rest[0], rest[1]], rest[2]);
        rest = &rest[3..];
    }
    if keys.is_empty() {
        return None;
    }

    let mut probes = Vec::new();
    while rest.len() >= 2 && probes.len() < MAX_PROBES {
        probes.push([rest[0], rest[1]]);
        rest = &rest[2..];
    }

    Some(Plan {
        block_size,
        shards,
        verify_checksums,
        enable_mmap,
        budget_probe,
        keys,
        probes,
    })
}

/// Value bytes for a key: sized by the record's selector so entry sizes vary
/// and a handful of entries overflow one block. Deterministic in the key so
/// the harness knows the exact expected value for every present key.
fn value_for(key: [u8; 2], len_sel: u8) -> Vec<u8> {
    let mut v = vec![key[0], key[1]];
    v.extend(std::iter::repeat_n(key[1], 6 + len_sel as usize % 120));
    v
}

fn sst_options(block_size: usize) -> Options {
    let mut options = Options::default();
    let mut block = BlockBasedOptions::default();
    block.set_block_size(block_size);
    options.set_block_based_table_factory(&block);
    // Compression variance belongs to the brr-sstfile targets; keep this one
    // aimed at the lookup + cache path.
    options.set_compression_type(DBCompressionType::None);
    options
}

/// Write the snapshot as `shards` contiguous, non-overlapping SST files — the
/// layout `SharedIndex::build` requires.
fn write_snapshot(
    dir: &Path,
    options: &Options,
    entries: &[([u8; 2], Vec<u8>)],
    shards: usize,
) -> Vec<PathBuf> {
    let shard_len = entries.len().div_ceil(shards).max(1);
    let mut paths = Vec::new();
    for (idx, shard) in entries.chunks(shard_len).enumerate() {
        let path = dir.join(format!("snap_{idx}.sst"));
        let mut builder = SstBuilder::new(&path, options).expect("create SST builder");
        for (key, value) in shard {
            builder.put(key, value).expect("put");
        }
        builder.finish().expect("finish SST");
        paths.push(path);
    }
    paths
}

/// A process-lifetime handle on the shared mmap reclaimer.
///
/// `MmapReclaimer::shared` keeps only a weak registry entry, so without a
/// strong handle every `enable_mmap` iteration would start a detached
/// `brr-mmap-reclaim` thread and let it exit once the store drops. That exit
/// runs the thread's TLS destructors concurrently with libFuzzer's per-input
/// leak check, and LeakSanitizer reports the half-torn-down thread state
/// (glibc's `__cxa_thread_atexit` nodes and the Rust values they own) as a
/// leak. Pinning one reclaimer makes the thread live as long as the process,
/// as it does in the server, where stores keep it alive.
static RECLAIMER: OnceLock<MmapReclaimer> = OnceLock::new();

fuzz_target!(
    init: {
        RECLAIMER.get_or_init(|| MmapReclaimer::shared().expect("start mmap reclaimer"));
    },
    |data: &[u8]| {
        let Some(plan) = parse(data) else { return };

        let entries: Vec<([u8; 2], Vec<u8>)> = plan
            .keys
            .iter()
            .map(|(&key, &len_sel)| (key, value_for(key, len_sel)))
            .collect();
        // The oracle: the exact value expected for any lookup key.
        let expected = |k: &[u8]| -> Option<Vec<u8>> {
            if k.len() == 2 {
                plan.keys
                    .get(&[k[0], k[1]])
                    .map(|&sel| value_for([k[0], k[1]], sel))
            } else {
                None
            }
        };

        let dir = tempfile::tempdir().expect("tempdir");
        let options = sst_options(plan.block_size);
        let paths = write_snapshot(dir.path(), &options, &entries, plan.shards);

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build tokio runtime");
        runtime.block_on(async {
            if plan.budget_probe {
                // A budget that cannot cover the store's fixed metadata overhead
                // must be refused at open — 0 is below any non-empty store's
                // overhead, so the reservation always fails.
                let cache = SstCache::new(0);
                let result = ReadOnlySstStore::open(
                    &paths,
                    false,
                    plan.verify_checksums,
                    plan.enable_mmap,
                    true,
                    Some(cache),
                    EntrySizeLimits::default(),
                )
                .await;
                assert!(
                    result.is_err(),
                    "zero-budget cache must be rejected at open (overhead > 0)"
                );
                return;
            }

            // Live cache + running background core: this is the path scan_cursor
            // never takes. The core shares the cache's inner state, so inserts the
            // handle queues reach the same cache the next lookup reads.
            let cache = SstCache::new(CACHE_BUDGET);
            let _core = cache.spawn_background_core(&tokio::runtime::Handle::current());

            let store = ReadOnlySstStore::open(
                &paths,
                false,
                plan.verify_checksums,
                plan.enable_mmap,
                true,
                Some(cache),
                EntrySizeLimits::default(),
            )
            .await
            .expect("open store");
            let handle = TokioStoreHandle::open(Arc::new(store))
                .await
                .expect("open handle");

            // Cold pass: every present key resolves to its exact stored value.
            // These are cache misses, so each queues an insert to the core.
            for (key, value) in &entries {
                let got = handle.get(key).await.expect("get errored on healthy store");
                assert_eq!(
                    got.as_deref(),
                    Some(value.as_slice()),
                    "cold get({key:?}) returned the wrong value"
                );
            }

            // Let the background core drain its channel and publish the inserts.
            for _ in 0..CORE_YIELDS {
                tokio::task::yield_now().await;
            }

            // Warm pass: identical answers, now (best-effort) served from cache.
            // A cache entry that corrupted or mis-keyed a block would diverge here.
            for (key, value) in &entries {
                let got = handle.get(key).await.expect("warm get errored");
                assert_eq!(
                    got.as_deref(),
                    Some(value.as_slice()),
                    "warm get({key:?}) diverged from the stored value"
                );
                assert!(
                    handle.exists(key).await.expect("exists errored"),
                    "exists({key:?}) disagreed with a successful get"
                );
            }

            // Arbitrary probe keys: answer matches the oracle exactly, and exists
            // agrees. Absent and malformed keys must return None, never panic.
            for probe in &plan.probes {
                let got = handle.get(probe).await.expect("probe get errored");
                assert_eq!(
                    got.as_deref(),
                    expected(probe).as_deref(),
                    "get({probe:?}) disagreed with the oracle"
                );
                assert_eq!(
                    handle.exists(probe).await.expect("probe exists errored"),
                    expected(probe).is_some(),
                    "exists({probe:?}) disagreed with get"
                );
            }

            // Odd-length / empty keys: never stored (keys are exactly 2 bytes), so
            // always None, and must not panic.
            for weird in [b"".as_slice(), b"\x00", b"\xff\xff\xff", &[0u8; 300]] {
                assert!(
                    handle
                        .get(weird)
                        .await
                        .expect("weird get errored")
                        .is_none(),
                    "non-2-byte key unexpectedly found"
                );
            }

            // multi_get must agree with the per-key gets, in order. Mix present
            // keys with the probes so both hit and miss entries share a batch.
            let mut batch: Vec<Vec<u8>> = entries.iter().map(|(k, _)| k.to_vec()).collect();
            batch.extend(plan.probes.iter().map(|p| p.to_vec()));
            let batch_refs: Vec<&[u8]> = batch.iter().map(|k| k.as_slice()).collect();
            let multi = handle
                .multi_get(&batch_refs)
                .await
                .expect("multi_get errored");
            assert_eq!(multi.len(), batch_refs.len(), "multi_get length mismatch");
            for (key, got) in batch_refs.iter().zip(&multi) {
                assert_eq!(
                    got.as_deref(),
                    expected(key).as_deref(),
                    "multi_get({key:?}) disagreed with the oracle"
                );
            }

            // Range scan over the whole keyspace: no phantom keys, correct values,
            // never more than the store holds.
            // Upper bound is 3 bytes so it sorts above every 2-byte key, including
            // [0xff, 0xff] — a 2-byte b"\xff\xff" end bound would exclude it.
            let scanned = handle
                .scan(b"", b"\xff\xff\xff", MAX_KEYS + 1)
                .await
                .expect("scan errored");
            assert!(
                scanned.len() <= entries.len(),
                "scan returned more pairs than the store holds"
            );
            for (key, value) in &scanned {
                assert_eq!(
                    expected(key).as_deref(),
                    Some(value.as_ref()),
                    "scan returned a phantom key or wrong value for {key:?}"
                );
            }
        });
    }
);
