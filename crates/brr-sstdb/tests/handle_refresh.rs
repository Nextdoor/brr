//! Refreshing a `StoreHandle` while the same thread serves reads.
//!
//! A worker opens a handle on the new store, swaps it in, and drops the old one
//! once its last read finishes, all on the io_uring thread that keeps serving.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use brr_sstdb::{EntrySizeLimits, ReadOnlySstStore, StoreHandle};

const NUM_KEYS: usize = 2_000;
const NUM_READERS: usize = 4;

fn value(version: usize, key: usize) -> String {
    format!("v{version}-value-{key:08}")
}

/// Open a store in which every value names `version`.
async fn open_version(dir: &std::path::Path, version: usize) -> Arc<ReadOnlySstStore> {
    let path = dir.join(format!("v{version}.sst"));
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_opts.set_bloom_filter(10.0, false);
    block_opts.set_partition_filters(true);
    let mut opts = rocksdb::Options::default();
    opts.set_block_based_table_factory(&block_opts);
    let mut builder = brr_testutil::sst::SstBuilder::new(&path, &opts).unwrap();
    for key in 0..NUM_KEYS {
        builder
            .put(
                format!("{key:08}").as_bytes(),
                value(version, key).as_bytes(),
            )
            .unwrap();
    }
    builder.finish().unwrap();

    // Without mmap every read suspends on io_uring, so reads and refreshes
    // interleave.
    let store = ReadOnlySstStore::open(
        &[path],
        false,
        true,
        false,
        true,
        EntrySizeLimits::default(),
    )
    .await
    .unwrap();
    Arc::new(store)
}

/// The handle being served, with the version of its store.
type Current = RefCell<Rc<(usize, StoreHandle)>>;

/// Read keys until `stop`, checking each value against the version of the handle
/// it was read through. Returns each read's latency, and adds to `overtaken` the
/// reads that finished after their handle was replaced.
async fn read_until_stopped(
    reader: usize,
    current: &Current,
    reads: &Cell<usize>,
    stop: &Cell<bool>,
    overtaken: &Cell<usize>,
) -> Vec<Duration> {
    let mut latencies = Vec::new();
    let mut key = reader * (NUM_KEYS / NUM_READERS);
    while !stop.get() {
        let serving = Rc::clone(&current.borrow());
        let (version, handle) = &*serving;
        let start = Instant::now();
        let got = handle.get(format!("{key:08}").as_bytes()).await.unwrap();
        latencies.push(start.elapsed());
        assert_eq!(
            got.as_deref(),
            Some(value(*version, key).as_bytes()),
            "reader {reader}, version {version}"
        );
        reads.set(reads.get() + 1);
        if !Rc::ptr_eq(&serving, &current.borrow()) {
            overtaken.set(overtaken.get() + 1);
        }
        key = (key + 1) % NUM_KEYS;
    }
    latencies
}

/// Swap in `refreshes` new handles, alternating between two stores, while
/// readers run. Before each swap, wait until `reads_between` more reads finish.
/// Returns the read latencies and how long each open took.
async fn refresh_under_reads(
    refreshes: usize,
    reads_between: usize,
) -> (Vec<Duration>, Vec<Duration>) {
    let dir = tempfile::tempdir().unwrap();
    let stores = [
        open_version(dir.path(), 0).await,
        open_version(dir.path(), 1).await,
    ];
    let open = |version: usize| StoreHandle::open(Arc::clone(&stores[version]));
    let current = RefCell::new(Rc::new((0, open(0).await.unwrap())));
    let reads = Cell::new(0);
    let stop = Cell::new(false);
    let overtaken = Cell::new(0);

    let readers = futures::future::join_all(
        (0..NUM_READERS)
            .map(|reader| read_until_stopped(reader, &current, &reads, &stop, &overtaken)),
    );
    let refresher = async {
        let mut opens = Vec::new();
        for refresh in 0..=refreshes {
            let target = reads.get() + reads_between;
            while reads.get() < target {
                compio::time::sleep(Duration::from_micros(100)).await;
            }
            if refresh == refreshes {
                break;
            }
            let version = (refresh + 1) % 2;
            let start = Instant::now();
            let handle = open(version).await.unwrap();
            opens.push(start.elapsed());
            // Readers may still be using the old handle; the last one drops it.
            drop(current.replace(Rc::new((version, handle))));
        }
        stop.set(true);
        opens
    };
    let (latencies, opens) = futures::future::join(readers, refresher).await;
    assert_eq!(opens.len(), refreshes);
    // Otherwise no read was in flight across a refresh, and nothing was tested.
    assert_eq!(overtaken.get() > 0, refreshes > 0);
    // Every reader has returned, so only `current` still holds a handle.
    assert_eq!(Rc::strong_count(&current.borrow()), 1);
    (latencies.concat(), opens)
}

/// Reads in flight across a refresh finish on the handle they started with, and
/// later reads see the new store.
#[test]
fn reads_stay_correct_while_handles_are_refreshed() {
    brr_testutil::uring::start(async {
        let (reads, _) = refresh_under_reads(20, 100).await;
        assert!(reads.len() >= 2_100, "only {} reads", reads.len());
    });
}

/// Prints how refreshing affects read latency. It asserts nothing about time,
/// because the numbers depend on what else the machine is doing.
///
/// Run: `cargo test -p brr-sstdb --release --test handle_refresh -- --ignored --nocapture`
#[test]
#[ignore = "measurement; run manually in release mode with --nocapture"]
fn measure_read_latency_during_refresh() {
    fn percentile(sorted: &[Duration], p: usize) -> Duration {
        sorted[(sorted.len() - 1) * p / 100]
    }

    brr_testutil::uring::start(async {
        for (name, refreshes, reads_between) in [("baseline", 0, 200_000), ("refresh", 200, 1_000)]
        {
            let (mut reads, mut opens) = refresh_under_reads(refreshes, reads_between).await;
            for (what, times) in [("read", &mut reads), ("open", &mut opens)] {
                if times.is_empty() {
                    continue;
                }
                times.sort_unstable();
                eprintln!(
                    "{name}: {} x {what}, p50 {:?}, p99 {:?}, max {:?}",
                    times.len(),
                    percentile(times, 50),
                    percentile(times, 99),
                    percentile(times, 100),
                );
            }
        }
    });
}
