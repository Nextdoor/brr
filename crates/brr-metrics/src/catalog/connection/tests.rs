use super::*;
use crate::testutil::{capture, family, series};

/// Each recorder feeds its own family, and an idle family publishes nothing.
#[test]
fn each_histogram_publishes_its_own_family() {
    let recorded = |record: fn()| {
        capture(|| {
            let shared = ConnectionShared::default();
            record();
            DataPlaneAggregator::with(|a| a.connection.merge_into(&shared));
            shared.emit();
        })
    };
    let expected = |commands: f64, seconds: f64| {
        series(
            [
                family("connection.commands_per_read", "", commands),
                family("connection.pipeline_duration_seconds", "", seconds),
            ]
            .into_iter()
            .flatten(),
        )
    };

    assert_eq!(
        recorded(|| record_commands_per_read(20)),
        expected(20.0, 0.0)
    );
    assert_eq!(
        recorded(|| record_pipeline_duration(0.25)),
        expected(0.0, 0.25)
    );
}
