use std::sync::atomic::Ordering;
use std::time::Duration;

use super::command::{record_duration, CmdKind, KeyspaceAccessMetrics};
use super::connection::{record_commands_per_read, record_pipeline_duration};
use super::sstfile::{record_block_read, CacheResult};
use super::storage::KeyspaceMemoryUsage;
use super::{data_plane, DataPlaneAggregator};
use crate::recorder::aggregator::WorkerAggregator;

/// End-to-end across the composed aggregator: recording goes into the per-thread
/// local, a merge drains both domains into the shared mirror, the local resets,
/// and a no-recorder publish is a safe no-op that zeroes the mirror.
#[test]
fn record_merge_accumulates_and_publish_is_noop_safe() {
    data_plane::install();

    // A keyspace registered after this worker's last drain drops its records
    // until the next drain picks the slot up — the aggregator must see nothing
    // from this record. This block runs before any other recording so the
    // pickup drain flushes nothing else.
    let ks = KeyspaceAccessMetrics::new("catalog-test-keyspace");
    let slot = ks.slot_index().expect("fresh registry has free slots");
    ks.record_scan();
    data_plane::drain_current_thread();
    let shared = DataPlaneAggregator::shared();
    let access_row = |i: usize| {
        let slots = shared.command.access_slots.read().unwrap();
        let row = &slots[i].row;
        (
            row.get.load(Ordering::Relaxed),
            row.mget.load(Ordering::Relaxed),
            row.scan.load(Ordering::Relaxed),
            row.hit.load(Ordering::Relaxed),
            row.miss.load(Ordering::Relaxed),
        )
    };
    assert_eq!(
        access_row(slot),
        (0, 0, 0, 0, 0),
        "pre-pickup records are dropped, not aggregated"
    );

    // One miss (with fetch latency) + one hit, both successful; two commands.
    record_block_read(
        4096,
        Some(Duration::from_micros(200)),
        CacheResult::Miss,
        true,
    );
    record_block_read(8192, None, CacheResult::Hit, true);
    record_duration(CmdKind::Get, 5.0e-4);
    record_duration(CmdKind::MGet, 1.2e-3);

    // Two read cycles' pipeline depths and wall-clock durations for the
    // connection-domain histograms.
    record_commands_per_read(20);
    record_commands_per_read(4);
    record_pipeline_duration(8.0e-4);
    record_pipeline_duration(1.5e-4);

    // The pickup drain above means one GET and one MGET now aggregate, along
    // with the per-key outcomes: the GET missed, the MGET found 2 of 3 keys.
    ks.record_get();
    ks.record_key_reads(0, 1);
    ks.record_mget();
    ks.record_key_reads(2, 1);

    // Nothing in the shared mirror until a merge.
    assert_eq!(shared.sstfile.read[0].load(Ordering::Relaxed), 0);
    assert_eq!(access_row(slot).0, 0);

    data_plane::drain_current_thread();

    assert_eq!(shared.sstfile.read[0].load(Ordering::Relaxed), 1, "hit");
    assert_eq!(shared.sstfile.read[1].load(Ordering::Relaxed), 1, "miss");
    // fetch_seconds only on the successful miss; size_bytes on both successes.
    assert_eq!(shared.sstfile.fetch_seconds.snapshot_total(), 1);
    assert_eq!(shared.sstfile.size_bytes.snapshot_total(), 2);
    assert_eq!(
        shared.command.duration[CmdKind::Get as usize].snapshot_total(),
        1
    );
    assert_eq!(
        shared.command.duration[CmdKind::MGet as usize].snapshot_total(),
        1
    );
    assert_eq!(
        access_row(slot),
        (1, 1, 0, 2, 2),
        "the GET and MGET aggregated with their key outcomes; the pre-pickup SCAN was dropped"
    );
    assert_eq!(
        shared.connection.commands_per_read.snapshot_total(),
        2,
        "both commands_per_read samples aggregated"
    );
    assert_eq!(
        shared.connection.pipeline_duration_seconds.snapshot_total(),
        2,
        "both pipeline_duration samples aggregated"
    );

    // The local resets on merge — a second merge adds nothing.
    data_plane::drain_current_thread();
    assert_eq!(shared.sstfile.read[0].load(Ordering::Relaxed), 1);

    // publish() with no recorder installed resolves no-op handles and must not
    // panic; it also drains the shared mirror to zero.
    data_plane::publish();
    assert_eq!(shared.sstfile.fetch_seconds.snapshot_total(), 0);
    assert_eq!(shared.sstfile.read[1].load(Ordering::Relaxed), 0);
    assert_eq!(access_row(slot).0, 0);
    assert_eq!(shared.connection.commands_per_read.snapshot_total(), 0);
    assert_eq!(
        shared.connection.pipeline_duration_seconds.snapshot_total(),
        0
    );
}

/// The spec documents this as how stale data-plane metrics can get, and how long
/// a new keyspace's counts can be dropped.
#[test]
fn workers_drain_every_second() {
    assert_eq!(data_plane::DRAIN_INTERVAL, Duration::from_secs(1));
}

/// `KeyspaceMemoryUsage::set` emits one `keyspace.memory_bytes` gauge per
/// component (index/bloom/dict), each carrying the keyspace label, and a
/// re-`set` overwrites (gauge, not counter) — the version-swap case.
#[test]
fn keyspace_memory_usage_emits_one_gauge_per_component() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    // Collect `keyspace.memory_bytes` gauges keyed by their `component` label,
    // asserting every one carries `keyspace="mem-test"`.
    let by_component = |snapshotter: &metrics_util::debugging::Snapshotter| {
        let mut out = std::collections::HashMap::new();
        for (key, _, _, value) in snapshotter.snapshot().into_vec() {
            if key.key().name() != "keyspace.memory_bytes" {
                continue;
            }
            let label = |name: &str| {
                key.key()
                    .labels()
                    .find(|l| l.key() == name)
                    .map(|l| l.value().to_string())
            };
            assert_eq!(label("keyspace").as_deref(), Some("mem-test"));
            if let DebugValue::Gauge(v) = value {
                out.insert(label("component").unwrap(), v.0);
            }
        }
        out
    };

    metrics::with_local_recorder(&recorder, || {
        let usage = KeyspaceMemoryUsage::new("mem-test");
        usage.set(12_582_912, 6_291_456, 0);

        let g = by_component(&snapshotter);
        assert_eq!(g["index"], 12_582_912.0);
        assert_eq!(g["bloom"], 6_291_456.0);
        assert_eq!(g["dict"], 0.0);

        // A second snapshot (e.g. a version swap) overwrites rather than adds.
        usage.set(1, 2, 3);
        let g = by_component(&snapshotter);
        assert_eq!(g["index"], 1.0);
        assert_eq!(g["bloom"], 2.0);
        assert_eq!(g["dict"], 3.0);
    });
}

/// Each failure adds one to its own series only, and the series without a
/// failure are already there at 0, so a first failure shows as an increase.
#[test]
fn coordinator_failures_are_counted_by_reason() {
    use super::storage::{
        CoordinatorMetrics, ManifestFetchFailureReason as Fetch,
        WorkerRefreshFailureReason as Refresh,
    };
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let coordinator = CoordinatorMetrics::new();
        coordinator.record_manifest_fetch_failure(Fetch::ExpiredToken);
        coordinator.record_worker_refresh_failure(Refresh::TimedOut);
        coordinator.record_worker_refresh_failure(Refresh::TimedOut);
        super::storage::keyspace_cleanup_retries("ks").increment(1);
    });
    let mut counters: Vec<_> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .map(|(key, _, _, value)| {
            let DebugValue::Counter(count) = value else {
                panic!("not a counter: {key:?}");
            };
            let labels: Vec<_> = key
                .key()
                .labels()
                .map(|label| format!("{}={}", label.key(), label.value()))
                .collect();
            let series = format!("{} {}", key.key().name(), labels.join(","));
            (series, count)
        })
        .collect();
    counters.sort();
    let fetch = |reason: &str| format!("coordinator.manifest_fetch_failures_total reason={reason}");
    let refresh =
        |reason: &str| format!("coordinator.worker_refresh_failures_total reason={reason}");
    assert_eq!(
        counters,
        [
            (fetch("access_denied"), 0),
            (fetch("credentials_unavailable"), 0),
            (fetch("expired_token"), 1),
            (fetch("filesystem"), 0),
            (fetch("invalid_location"), 0),
            (fetch("object_store"), 0),
            (fetch("other"), 0),
            (refresh("channel_closed"), 0),
            (refresh("channel_full"), 0),
            (refresh("died"), 0),
            (refresh("failed"), 0),
            (refresh("timed_out"), 2),
            ("keyspace.cleanup_retries_total keyspace=ks".to_string(), 1),
        ]
    );
}
