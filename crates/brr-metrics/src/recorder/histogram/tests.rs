use super::*;
use crate::testutil::{capture, gauge, series};

/// Half a sub-bucket: the error the spec documents as ~0.8%.
const MAX_RELATIVE_ERROR: f64 = 1.0 / 128.0;

#[test]
fn every_bucket_maps_back_to_itself() {
    for index in 0..NUM_BUCKETS {
        assert_eq!(bucket_index(bucket_representative(index)), index);
    }
    // 64 for each of the 62 powers of two in [2^-30, 2^32), less the 4 below
    // 1e-9, plus one that starts at 2^32.
    assert_eq!(NUM_BUCKETS, 62 * 64 - 4 + 1);
}

#[test]
fn a_value_is_within_the_documented_error_of_its_bucket() {
    let mut value = MIN_VALUE;
    while value <= MAX_VALUE {
        let representative = bucket_representative(bucket_index(value));
        let error = (representative - value).abs() / value;
        assert!(error <= MAX_RELATIVE_ERROR, "{value}: off by {error}");
        value *= 1.003;
    }
}

/// The limits are the spec's, written out so that moving the constants fails.
#[test]
fn values_outside_the_range_saturate() {
    let last = NUM_BUCKETS - 1;
    for (value, index) in [
        (0.0, 0),
        (-0.0, 0),
        (-5.0, 0),
        (f64::NEG_INFINITY, 0),
        (f64::NAN, 0),
        (-f64::NAN, 0),
        (f64::MIN_POSITIVE, 0),
        (1.0e-9, 0),
        // The next bucket starts at 1.0041e-9.
        (1.005e-9, 1),
        (4_294_967_295.0, last - 1),
        (4_294_967_296.0, last),
        (8_589_934_592.0, last),
        (f64::INFINITY, last),
    ] {
        assert_eq!(bucket_index(value), index, "{value}");
    }
    assert_eq!((MIN_VALUE, MAX_VALUE), (1.0e-9, 4_294_967_296.0));
}

#[test]
fn quantiles_pick_the_bucket_holding_the_rank() {
    // Ranks 1, 2-3 and 4-10.
    let counts = [1, 0, 2, 7];
    let at = |q| quantile_from_counts(&counts, 10, q);
    assert_eq!(at(0.0), Some(bucket_representative(0)), "rank 0 means 1");
    assert_eq!(at(0.1), Some(bucket_representative(0)));
    assert_eq!(at(0.11), Some(bucket_representative(2)), "rounds up to 2");
    assert_eq!(at(0.3), Some(bucket_representative(2)));
    assert_eq!(at(0.31), Some(bucket_representative(3)));
    assert_eq!(at(1.0), Some(bucket_representative(3)));
    assert_eq!(
        at(1.5),
        Some(bucket_representative(3)),
        "capped at the total"
    );

    assert_eq!(quantile_from_counts(&[0, 0], 0, 0.5), None);
    assert_eq!(quantile_from_counts(&[1], 2, 1.0), None, "fewer than total");
}

/// 1,000 samples placed so that every member of the family lands in a bucket of
/// its own, recorded by two workers.
#[test]
fn a_histogram_publishes_each_quantile_the_mean_and_the_maximum() {
    let samples = [
        (500, 1.0),
        (400, 2.0),
        (50, 4.0),
        (40, 8.0),
        (9, 16.0),
        (1, 32.0),
    ];
    let published = capture(|| {
        let shared = SharedHistogram::new(|suffix| metrics::gauge!(format!("h.{suffix}")));
        let mut workers = [LocalHistogram::EMPTY, LocalHistogram::EMPTY];
        for (count, value) in samples {
            for i in 0..count {
                workers[i % 2].record(value);
            }
        }
        for worker in &mut workers {
            worker.merge_into(&shared);
            // Already drained, so this adds nothing.
            worker.merge_into(&shared);
        }
        assert_eq!(shared.snapshot_total(), 1000);
        shared.publish();
        assert_eq!(shared.snapshot_total(), 0);
        // An idle interval keeps the last values.
        shared.publish();
    });

    let bucket = |value| bucket_representative(bucket_index(value));
    let sum: f64 = samples.iter().map(|&(n, v)| n as f64 * bucket(v)).sum();
    assert_eq!(
        published,
        series([
            ("h.p50{}", gauge(bucket(1.0))),
            ("h.p90{}", gauge(bucket(2.0))),
            ("h.p95{}", gauge(bucket(4.0))),
            ("h.p99{}", gauge(bucket(8.0))),
            ("h.p999{}", gauge(bucket(16.0))),
            ("h.avg{}", gauge(sum / 1000.0)),
            ("h.max{}", gauge(bucket(32.0))),
        ])
    );
}

/// The next interval replaces the last one rather than adding to it.
#[test]
fn each_publish_covers_only_its_own_interval() {
    let published = capture(|| {
        let shared = SharedHistogram::new(|suffix| metrics::gauge!(format!("h.{suffix}")));
        let mut worker = LocalHistogram::EMPTY;
        for value in [64.0, 0.5] {
            worker.record(value);
            worker.merge_into(&shared);
            shared.publish();
        }
    });
    assert_eq!(published, series(crate::testutil::family("h", "", 0.5)));
}
