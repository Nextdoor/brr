//! Captures the metrics a test records, so it can assert what was counted.

use metrics_util::debugging::{DebugValue, DebuggingRecorder};

/// Run `test` to its end on a new single-threaded runtime whose clock is
/// paused, and return the counters it left as `(name{key=value,…}, count)`,
/// sorted. Counters that stayed at 0 are left out. What other threads record,
/// such as those of `spawn_blocking`, is not captured.
pub(crate) fn counters_after(test: impl std::future::Future<Output = ()>) -> Vec<(String, u64)> {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(test);
    });
    let mut counters: Vec<_> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter_map(|(key, _, _, value)| {
            let DebugValue::Counter(count @ 1..) = value else {
                return None;
            };
            let labels: Vec<_> = key
                .key()
                .labels()
                .map(|label| format!("{}={}", label.key(), label.value()))
                .collect();
            Some((
                format!("{}{{{}}}", key.key().name(), labels.join(",")),
                count,
            ))
        })
        .collect();
    counters.sort();
    counters
}
