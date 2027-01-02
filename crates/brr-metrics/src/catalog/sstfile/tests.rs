use super::*;
use crate::testutil::{capture, counter, family, series, Series};

/// What one worker's `record_block_read` calls publish.
fn published(record: impl FnOnce()) -> Series {
    capture(|| {
        let shared = BlockShared::default();
        record();
        DataPlaneAggregator::with(|a| a.sstfile.merge_into(&shared));
        shared.emit();
    })
}

fn expected(hits: u64, misses: u64, fetch_seconds: f64, size_bytes: f64) -> Series {
    let mut all = series([
        ("sst.block.read{result=hit}", counter(hits)),
        ("sst.block.read{result=miss}", counter(misses)),
    ]);
    all.extend(family(
        "sst.block.fetch_seconds",
        "result=miss",
        fetch_seconds,
    ));
    all.extend(family("sst.block.size_bytes", "", size_bytes));
    all
}

#[test]
fn a_hit_counts_and_records_only_its_size() {
    assert_eq!(
        published(|| record_block_read(4096, None, CacheResult::Hit, true)),
        expected(1, 0, 0.0, 4096.0)
    );
}

#[test]
fn a_miss_also_records_its_fetch_latency() {
    let fetch = Some(Duration::from_millis(3));
    assert_eq!(
        published(|| record_block_read(8192, fetch, CacheResult::Miss, true)),
        expected(0, 1, 0.003, 8192.0)
    );
}

/// A failed read still counts, but its size and latency would skew the
/// distributions.
#[test]
fn a_failed_read_is_only_counted() {
    let fetch = Some(Duration::from_millis(3));
    assert_eq!(
        published(|| record_block_read(8192, fetch, CacheResult::Miss, false)),
        expected(0, 1, 0.0, 0.0)
    );
    assert_eq!(
        published(|| record_block_read(4096, None, CacheResult::Hit, false)),
        expected(1, 0, 0.0, 0.0)
    );
}

/// Counts add up across workers, and neither a second merge nor a second
/// publish reports them again.
#[test]
fn reads_add_across_workers_and_are_published_once() {
    let published = capture(|| {
        let shared = BlockShared::default();
        for reads in [2, 3] {
            let mut worker = Box::new(BlockLocal::EMPTY);
            for _ in 0..reads {
                worker.record(4096, None, CacheResult::Hit, true);
            }
            worker.merge_into(&shared);
            worker.merge_into(&shared);
        }
        shared.emit();
        shared.emit();
    });
    assert_eq!(published, expected(5, 0, 0.0, 4096.0));
}
