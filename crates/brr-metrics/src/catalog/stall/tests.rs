use super::*;
use crate::testutil::{capture, counter, histogram, series};

#[test]
fn stalls_and_their_causes_are_counted_separately() {
    let recorded = capture(|| {
        let stalls = StallMetrics::default();
        stalls.record_stall(0.25);
        stalls.record_stall(1.5);
        for (cause, times) in [
            (StallCause::CpuWait, 1),
            (StallCause::Running, 2),
            (StallCause::Blocked, 3),
        ] {
            for _ in 0..times {
                stalls.record_cause(cause);
            }
        }
    });
    assert_eq!(
        recorded,
        series([
            ("data_plane.stalls{}", counter(2)),
            (
                "data_plane.stall_duration_seconds{}",
                histogram(&[0.25, 1.5])
            ),
            ("data_plane.classified_stalls{cause=cpu_wait}", counter(1)),
            ("data_plane.classified_stalls{cause=running}", counter(2)),
            ("data_plane.classified_stalls{cause=blocked}", counter(3)),
        ])
    );
}
