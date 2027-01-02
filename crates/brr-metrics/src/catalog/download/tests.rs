use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};

use super::*;
use crate::testutil::{capture, counter, gauge, histogram, series, TestRecorder};

#[test]
fn each_handle_records_its_own_series() {
    let recorded = capture(|| {
        let downloads = DownloadMetrics::default();
        downloads.fetch_bytes.increment(1);
        downloads.verify_bytes.increment(2);
        downloads.fetch_retries_range.increment(3);
        downloads.fetch_retries_file.increment(4);
        downloads.verify_mismatch.increment(5);
        downloads.file_duration.record(6.5);
    });
    assert_eq!(
        recorded,
        series([
            ("content_store.fetch_bytes_total{}", counter(1)),
            ("content_store.verify_bytes_total{}", counter(2)),
            ("content_store.fetch_retries_total{kind=range}", counter(3)),
            ("content_store.fetch_retries_total{kind=file}", counter(4)),
            ("content_store.verify_mismatch_total{}", counter(5)),
            ("content_store.fetch_in_flight{}", gauge(0.0)),
            ("content_store.verify_in_flight{}", gauge(0.0)),
            ("content_store.file_duration_seconds{}", histogram(&[6.5])),
        ])
    );
}

/// The gauges and the readable counts agree at every step, whether a guard is
/// dropped or unwound, fetches are not mixed up with verifications, and clones
/// share one count.
#[test]
fn guards_hold_the_gauges_and_the_readable_counts() {
    let recorder = TestRecorder::default();
    metrics::with_local_recorder(&recorder, || {
        let downloads = DownloadMetrics::new();
        let clone = downloads.clone();
        let assert_in_flight = |fetching: u32, verifying: u32| {
            for handle in [&downloads, &clone] {
                assert_eq!(handle.fetch_in_flight(), u64::from(fetching));
                assert_eq!(handle.verify_in_flight(), u64::from(verifying));
            }
            let recorded = recorder.series();
            let exported = |name: &str| recorded[name].clone();
            assert_eq!(
                exported("content_store.fetch_in_flight{}"),
                gauge(f64::from(fetching))
            );
            assert_eq!(
                exported("content_store.verify_in_flight{}"),
                gauge(f64::from(verifying))
            );
        };

        assert_in_flight(0, 0);
        let first = downloads.enter_fetch();
        let second = clone.enter_fetch();
        assert_in_flight(2, 0);
        let verify = downloads.enter_verify();
        assert_in_flight(2, 1);
        drop(first);
        assert_in_flight(1, 1);
        drop(verify);
        assert_in_flight(1, 0);

        let unwound = catch_unwind(AssertUnwindSafe(|| {
            let _verify = downloads.enter_verify();
            assert_in_flight(1, 1);
            resume_unwind(Box::new("cancelled"));
        }));
        assert_eq!(unwound.unwrap_err().downcast_ref(), Some(&"cancelled"));
        assert_in_flight(1, 0);
        drop(second);
        assert_in_flight(0, 0);
    });
}
