//! `init` with every exporter disabled. The recorder is process-global, so each
//! exporter combination has its own test binary.

use brr_metrics::MetricsInit;

/// No recorder is installed: recording stays a no-op, another `init` is fine,
/// and the process is still free to install a recorder.
#[test]
fn disabled_metrics_install_no_recorder() {
    let config = MetricsInit {
        prometheus: false,
        dogstatsd: None,
        global_tags: vec![("cluster".to_string(), "test".to_string())],
    };
    for _ in 0..2 {
        assert!(brr_metrics::init(&config).prometheus.is_none());
    }
    brr_metrics::get().connections_total.increment(1);
    brr_metrics::data_plane::publish();

    metrics::set_global_recorder(metrics::NoopRecorder).expect("no recorder was installed");
}
