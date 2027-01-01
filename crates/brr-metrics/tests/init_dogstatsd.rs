//! `init` with only DogStatsD enabled. The recorder is process-global, so each
//! exporter combination has its own test binary.

#[path = "support/agent.rs"]
mod agent;

use agent::Agent;
use brr_metrics::{DogstatsdInit, MetricsInit, StallMetrics};

#[test]
fn dogstatsd_sends_prefixed_tagged_metrics_and_no_distributions() {
    let agent = Agent::start();
    let handles = brr_metrics::init(&MetricsInit {
        prometheus: false,
        dogstatsd: Some(DogstatsdInit {
            address: agent.address(),
            prefix: Some("brr".to_string()),
            entity_id: Some("pod-uid".to_string()),
        }),
        global_tags: vec![("cluster".to_string(), "test".to_string())],
    });
    assert!(handles.prometheus.is_none());

    brr_metrics::get().connections_total.increment(3);
    brr_metrics::connection_active_gauge(2).set(5.0);
    StallMetrics::new().record_stall(0.25);

    let received = agent.receive_all(&[
        "brr.connection.accepted:3|c|#cluster:test,dd.internal.entity_id:pod-uid",
        "brr.connection.active:5.0|g|#thread:2,cluster:test,dd.internal.entity_id:pod-uid",
        "brr.data_plane.stall_duration_seconds:0.25|h|#cluster:test,dd.internal.entity_id:pod-uid",
    ]);
    let distributions: Vec<_> = received.iter().filter(|l| l.contains("|d")).collect();
    assert_eq!(distributions, Vec::<&String>::new());
}
