//! `init` with only DogStatsD enabled. The recorder is process-global, so each
//! exporter combination has its own test binary.

#[path = "support/agent.rs"]
mod agent;

use agent::Agent;
use brr_metrics::download::DownloadMetrics;
use brr_metrics::storage::{KeyspaceUpdateMetrics, KeyspaceWarmMetrics};
use brr_metrics::{DogstatsdInit, MetricsInit, StallMetrics};

/// Without a pod UID, the only tags are the metric's own and the global ones.
/// Every histogram goes out as `|h`; a distribution would be `|d`.
#[test]
fn dogstatsd_sends_prefixed_tagged_metrics_and_plain_histograms() {
    let agent = Agent::start();
    let handles = brr_metrics::init(&MetricsInit {
        prometheus: false,
        dogstatsd: Some(DogstatsdInit {
            address: agent.address(),
            prefix: Some("brr".to_string()),
            entity_id: None,
        }),
        global_tags: vec![("cluster".to_string(), "test".to_string())],
    });
    assert!(handles.prometheus.is_none());

    brr_metrics::get().connections_total.increment(3);
    brr_metrics::connection_active_gauge(2).set(5.0);
    StallMetrics::new().record_stall(0.25);
    DownloadMetrics::new().file_duration.record(0.5);
    KeyspaceUpdateMetrics::new("ks")
        .phase_ingesting()
        .record(0.75);
    KeyspaceWarmMetrics::new("ks").record_duration(1.5);

    agent.receive_all(&[
        "brr.connection.accepted:3|c|#cluster:test",
        "brr.connection.active:5.0|g|#thread:2,cluster:test",
        "brr.data_plane.stall_duration_seconds:0.25|h|#cluster:test",
        "brr.content_store.file_duration_seconds:0.5|h|#cluster:test",
        "brr.keyspace.update.phase_duration_seconds:0.75|h|#keyspace:ks,phase:ingesting,cluster:test",
        "brr.keyspace.warm.duration_seconds:1.5|h|#keyspace:ks,cluster:test",
    ]);
}
