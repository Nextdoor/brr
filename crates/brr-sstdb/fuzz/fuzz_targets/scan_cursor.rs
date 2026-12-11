//! Fuzz target for the positioned SCAN path of the snapshot store.
//!
//! Each iteration materializes a small real store (sharded snapshot SST files
//! via the same `SstFileWriter` production tooling uses), then drives
//! `scan_positioned` the way a Valkey client drives SCAN — feeding each
//! returned cursor back in — and checks the invariants that make an opaque,
//! quantized cursor safe to hand to clients:
//!
//! 1. **No livelock.** The cursor walk is deterministic on a read-only store,
//!    so any repeated cursor value proves an infinite client loop. A mid-scan
//!    `next` must in particular never equal `START`: raw 0 tells the client
//!    "scan complete" / "start over" depending on the layer above, and either
//!    reading is wrong.
//! 2. **Completeness, no phantoms.** A full walk from `START` must return
//!    exactly the stored key set (quantized resumes may duplicate, never
//!    skip), and nothing else.
//! 3. **Legacy delta-bit cursors restart, never skip.** Bit 35 marks cursors
//!    minted by pre-snapshot-only binaries; the documented contract (#884) is
//!    a restart from the beginning. A walk resumed from any such cursor must
//!    therefore also return the *complete* key set.
//! 4. **Hostile cursors.** `from_raw` on arbitrary u64s must never panic,
//!    error, livelock, or produce phantom keys. Garbage non-legacy cursors
//!    may legitimately skip; the walk must still terminate on real keys only.
//! 5. **Roundtrip.** Every engine-produced cursor survives
//!    `from_raw(to_raw(c))` unchanged.
//! 6. **Tombstone rejection.** A snapshot is complete, so an SST reporting
//!    deletions is a producer bug: `ReadOnlySstStore::open` must refuse the
//!    store. A slice of inputs probes exactly that.
//!
//! The input is parsed by hand (no `Arbitrary` derive — see the connection
//! target for why): a 3-byte header, then 3-byte key records, then up to two
//! 8-byte hostile cursor values from the tail.
//!
//! Run with:
//!   cd crates/brr-sstdb && cargo fuzz run scan_cursor

#![no_main]

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use brr_sstdb::{EngineScanCursor, EntrySizeLimits, ReadOnlySstStore, TokioStoreHandle};
use brr_testutil::sst::SstBuilder;
use libfuzzer_sys::fuzz_target;
use rocksdb::{BlockBasedOptions, DBCompressionType, Options};

/// Bounds per-iteration work: at most this many distinct keys per store.
const MAX_KEYS: usize = 48;

/// SCAN COUNT values stay small so batch boundaries (where cursor bugs live)
/// occur often; the engine's own ceiling is far above this.
const MAX_LIMIT: usize = 32;

/// The reserved pre-snapshot-only delta-layer flag (bit 35). A cursor
/// carrying it must restart the scan from the beginning (see handle.rs).
const LEGACY_DELTA_LAYER_BIT: u64 = 1 << 35;

/// The 36-bit range `from_raw` masks to; bits above it are ignored entirely.
const ENGINE_CURSOR_MASK: u64 = (1 << 36) - 1;

struct Plan {
    limit: usize,
    block_size: usize,
    shards: usize,
    /// Probe the open-time tombstone rejection instead of scanning.
    tombstone_probe: bool,
    /// key → value-length selector.
    keys: BTreeMap<[u8; 2], u8>,
    hostile: Vec<u64>,
}

/// Layout: `[limit_sel, block_sel, misc]`, then 3-byte records
/// `[key_hi, key_lo, len_sel]` (later records win on duplicate keys), then up
/// to two little-endian u64s from whatever remains.
fn parse(data: &[u8]) -> Option<Plan> {
    if data.len() < 6 {
        return None;
    }
    let limit = 1 + (data[0] as usize) % MAX_LIMIT;
    // 512..2048: small enough that a few dozen entries span multiple blocks,
    // so cursors position across block boundaries, not just within one block.
    let block_size = 512usize << (data[1] % 3);
    let shards = 1 + (data[2] as usize & 1);
    // Rare on purpose: most inputs should exercise the scan invariants, with
    // a steady trickle pinning the open-time rejection.
    let tombstone_probe = data[2] >> 4 == 0xF;

    let mut rest = &data[3..];
    let mut keys = BTreeMap::new();
    while rest.len() >= 3 && keys.len() < MAX_KEYS {
        keys.insert([rest[0], rest[1]], rest[2]);
        rest = &rest[3..];
    }
    if keys.is_empty() {
        return None;
    }

    let mut hostile = Vec::new();
    while rest.len() >= 8 && hostile.len() < 2 {
        hostile.push(u64::from_le_bytes(rest[..8].try_into().unwrap()));
        rest = &rest[8..];
    }

    Some(Plan {
        limit,
        block_size,
        shards,
        tombstone_probe,
        keys,
        hostile,
    })
}

/// Value bytes for a key: sized by the record's selector so entry sizes vary
/// and a handful of entries overflow one block. Contents are irrelevant —
/// SCAN returns keys only.
fn value_for(key: [u8; 2], len_sel: u8) -> Vec<u8> {
    vec![key[1]; 8 + len_sel as usize % 120]
}

fn sst_options(block_size: usize) -> Options {
    let mut options = Options::default();
    let mut block = BlockBasedOptions::default();
    block.set_block_size(block_size);
    options.set_block_based_table_factory(&block);
    // Compression variance belongs to the brr-sstfile targets; keep this one
    // aimed at cursor arithmetic.
    options.set_compression_type(DBCompressionType::None);
    options
}

/// Write the snapshot as `shards` contiguous, non-overlapping SST files —
/// the layout `SharedIndex::build` requires.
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

/// Drive SCAN like a client from `start` until exhaustion, enforcing the
/// cursor invariants. Returns the distinct keys collected.
async fn walk(
    handle: &TokioStoreHandle,
    start: EngineScanCursor,
    limit: usize,
    live: &BTreeSet<Vec<u8>>,
    max_calls: usize,
) -> BTreeSet<Vec<u8>> {
    let mut cursor = start;
    let mut seen_cursors = HashSet::new();
    seen_cursors.insert(cursor.to_raw());
    let mut collected = BTreeSet::new();

    for _ in 0..max_calls {
        let result = handle
            .scan_positioned(cursor, limit)
            .await
            .expect("scan_positioned errored on a healthy store");
        for key in result.keys {
            assert!(live.contains(&key), "scan returned phantom key {key:?}");
            collected.insert(key);
        }
        match result.next {
            None => return collected,
            Some(next) => {
                assert_eq!(
                    EngineScanCursor::from_raw(next.to_raw()),
                    next,
                    "cursor does not survive to_raw/from_raw"
                );
                assert_ne!(
                    next,
                    EngineScanCursor::START,
                    "mid-scan next cursor collides with START"
                );
                assert!(
                    seen_cursors.insert(next.to_raw()),
                    "cursor {:#x} repeated — a client following cursors would livelock",
                    next.to_raw()
                );
                cursor = next;
            }
        }
    }
    panic!("scan did not exhaust within {max_calls} calls — stalled forward progress");
}

fuzz_target!(|data: &[u8]| {
    let Some(plan) = parse(data) else { return };

    let entries: Vec<([u8; 2], Vec<u8>)> = plan
        .keys
        .iter()
        .map(|(&key, &len_sel)| (key, value_for(key, len_sel)))
        .collect();
    let live: BTreeSet<Vec<u8>> = entries.iter().map(|(key, _)| key.to_vec()).collect();

    let dir = tempfile::tempdir().expect("tempdir");
    let options = sst_options(plan.block_size);
    let mut paths = write_snapshot(dir.path(), &options, &entries, plan.shards);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime");
    runtime.block_on(async {
        if plan.tombstone_probe {
            // A snapshot is complete: an SST carrying a deletion is a producer
            // bug and the whole store must be refused at open.
            let path = dir.path().join("tombstone.sst");
            let mut builder = SstBuilder::new(&path, &options).expect("create SST builder");
            builder.delete(b"\xfe\xfetombstone-probe").expect("delete");
            builder.finish().expect("finish SST");
            paths.push(path);

            let result = ReadOnlySstStore::open(
                &paths,
                false,
                true,
                false,
                true,
                None,
                EntrySizeLimits::default(),
            )
            .await;
            assert!(
                result.is_err(),
                "store with a tombstone-bearing SST must be rejected at open"
            );
            return;
        }

        let store =
            ReadOnlySstStore::open(
                &paths,
                false,
                true,
                false,
                true,
                None,
                EntrySizeLimits::default(),
            )
                .await
                .expect("open store");
        let handle = TokioStoreHandle::open(Arc::new(store))
            .await
            .expect("open handle");

        // Quantized resumes may re-serve a bucket per call, but each call must
        // advance the coarse cursor; entries + slack comfortably covers every
        // legitimate walk while still proving termination.
        let max_calls = 2 * plan.keys.len() + 32;

        // Full client walk: exact key-set recovery.
        let collected = walk(
            &handle,
            EngineScanCursor::START,
            plan.limit,
            &live,
            max_calls,
        )
        .await;
        assert_eq!(
            collected, live,
            "full scan walk missed keys (skipped) or returned extras"
        );

        // COUNT=0 contract: no progress, same cursor handed back (the layer
        // above enforces a positive COUNT; the engine must not spin or skip).
        let zero = handle
            .scan_positioned(EngineScanCursor::START, 0)
            .await
            .expect("limit-0 scan errored");
        assert!(zero.keys.is_empty(), "limit-0 scan returned keys");
        assert_eq!(
            zero.next,
            Some(EngineScanCursor::START),
            "limit-0 scan moved the cursor"
        );

        // Hostile cursors: bounded, panic-free, phantom-free termination. A
        // cursor carrying the legacy delta-layer bit has a stronger contract:
        // it restarts from the beginning (duplicates, never skips), so the
        // walk must recover the complete key set.
        for raw in plan.hostile {
            let recovered = walk(
                &handle,
                EngineScanCursor::from_raw(raw),
                plan.limit,
                &live,
                max_calls,
            )
            .await;
            if raw & ENGINE_CURSOR_MASK & LEGACY_DELTA_LAYER_BIT != 0 {
                assert_eq!(
                    recovered, live,
                    "legacy delta-bit cursor {raw:#x} must restart from the \
                     beginning and recover every key"
                );
            }
        }
    });
});
