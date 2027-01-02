//! `init` with both exporters enabled. The recorder is process-global, so each
//! exporter combination has its own test binary.

#[path = "support/agent.rs"]
mod agent;

use agent::Agent;
use brr_metrics::{DogstatsdInit, MetricsInit, StallMetrics};

/// One record reaches both exporters, each under its own naming. The pod
/// tag goes only to DogStatsD, which adds no prefix when none is configured.
#[test]
fn both_exporters_receive_each_metric() {
    let agent = Agent::start();
    let prometheus = brr_metrics::init(&MetricsInit {
        prometheus: true,
        dogstatsd: Some(DogstatsdInit {
            address: agent.address(),
            prefix: None,
            entity_id: Some("pod-uid".to_string()),
        }),
        global_tags: vec![("cluster".to_string(), "test".to_string())],
    })
    .prometheus
    .expect("a Prometheus handle");

    brr_metrics::get().connections_total.increment(3);
    brr_metrics::connection_active_gauge(2).set(5.0);
    StallMetrics::new().record_stall(0.25);

    let rendered = prometheus.render();
    assert!(!rendered.contains("pod-uid"), "{rendered}");
    for line in [
        "brr_connection_accepted{cluster=\"test\"} 3",
        "brr_connection_active{cluster=\"test\",thread=\"2\"} 5",
        "brr_data_plane_stall_duration_seconds_sum{cluster=\"test\"} 0.25",
        "brr_data_plane_stall_duration_seconds_count{cluster=\"test\"} 1",
    ] {
        assert!(rendered.lines().any(|l| l == line), "{line}:\n{rendered}");
    }
    agent.receive_all(&[
        "connection.accepted:3|c|#cluster:test,dd.internal.entity_id:pod-uid",
        "connection.active:5.0|g|#thread:2,cluster:test,dd.internal.entity_id:pod-uid",
        "data_plane.stall_duration_seconds:0.25|h|#cluster:test,dd.internal.entity_id:pod-uid",
    ]);
}
