//! `init` with only Prometheus enabled, from recording to the scraped text. The
//! recorder is process-global, so each exporter combination has its own test
//! binary.

use std::collections::BTreeSet;
use std::time::Duration;

use brr_metrics::{
    data_plane, CacheResult, CmdKind, CmdTimer, KeyspaceAccessMetrics, MetricsInit, StallMetrics,
};

#[test]
fn prometheus_renders_what_workers_and_the_control_plane_record() {
    let config = MetricsInit {
        prometheus: true,
        dogstatsd: None,
        global_tags: vec![
            ("cluster".to_string(), "test".to_string()),
            ("env".to_string(), "ci".to_string()),
        ],
    };
    let prometheus = brr_metrics::init(&config)
        .prometheus
        .expect("a Prometheus handle");

    // Control plane: straight through the facade.
    brr_metrics::get().connections_total.increment(3);
    StallMetrics::new().record_stall(0.25);

    // Data plane: two workers, each draining on its own thread.
    let keyspace = KeyspaceAccessMetrics::new("ks");
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                data_plane::install();
                // The first drain picks up the keyspace.
                data_plane::drain_current_thread();
                keyspace.record_get();
                keyspace.record_key_reads(2, 1);
                drop(CmdTimer::new(CmdKind::Get));
                brr_metrics::connection::record_commands_per_read(4);
                let fetch = Some(Duration::from_millis(1));
                brr_metrics::sstfile::record_block_read(4096, fetch, CacheResult::Miss, true);
                data_plane::drain_current_thread();
            });
        }
    });
    let gets = "brr_command_count{cluster=\"test\",env=\"ci\",cmd=\"get\",keyspace=\"ks\"}";
    assert!(
        prometheus.render().contains(&format!("{gets} 0\n")),
        "drained counts wait for the publish"
    );
    data_plane::publish();

    let rendered = prometheus.render();
    let lines: BTreeSet<&str> = rendered.lines().collect();
    for line in [
        "# HELP brr_connection_accepted Total client connections accepted",
        "# TYPE brr_connection_accepted counter",
        "brr_connection_accepted{cluster=\"test\",env=\"ci\"} 3",
        "# TYPE brr_data_plane_stall_duration_seconds summary",
        "brr_data_plane_stall_duration_seconds_count{cluster=\"test\",env=\"ci\"} 1",
        &format!("{gets} 2"),
        "brr_keyspace_key_read{cluster=\"test\",env=\"ci\",result=\"hit\",keyspace=\"ks\"} 4",
        "brr_keyspace_key_read{cluster=\"test\",env=\"ci\",result=\"miss\",keyspace=\"ks\"} 2",
        "brr_sst_block_read{cluster=\"test\",env=\"ci\",result=\"miss\"} 2",
        "# TYPE brr_sst_block_size_bytes_p50 gauge",
        // 4 and 4096 are the lower edges of their buckets, 1/64 wide.
        "brr_connection_commands_per_read_max{cluster=\"test\",env=\"ci\"} 4.03125",
        "brr_sst_block_size_bytes_p50{cluster=\"test\",env=\"ci\"} 4128",
    ] {
        assert!(lines.contains(line), "{line}:\n{rendered}");
    }
    let get_duration = "brr_command_duration_seconds_p99{cluster=\"test\",env=\"ci\",cmd=\"get\"} ";
    let value: f64 = rendered
        .lines()
        .find_map(|l| l.strip_prefix(get_duration))
        .expect("a GET duration")
        .parse()
        .expect("a number");
    assert!(value > 0.0, "the timers' durations were published");

    // The recorder can only be installed once.
    let second = std::panic::catch_unwind(|| brr_metrics::init(&config).prometheus.is_some());
    let panic = second.expect_err("a second init must panic");
    let message = panic.downcast_ref::<String>().expect("a formatted message");
    assert!(
        message.starts_with("failed to install Prometheus recorder"),
        "{message}"
    );
}
