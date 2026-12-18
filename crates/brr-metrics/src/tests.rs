use super::*;

// ---- metric_enum! generated types ------------------------------------

#[test]
fn cmd_kind_count_matches_variants() {
    assert_eq!(CmdKind::COUNT, 9);
}

#[test]
fn cmd_kind_labels_match_variants() {
    assert_eq!(CmdKind::Get.as_str(), "get");
    assert_eq!(CmdKind::MGet.as_str(), "mget");
    assert_eq!(CmdKind::Exists.as_str(), "exists");
    assert_eq!(CmdKind::Scan.as_str(), "scan");
    assert_eq!(CmdKind::Ping.as_str(), "ping");
    assert_eq!(CmdKind::Echo.as_str(), "echo");
    assert_eq!(CmdKind::Cluster.as_str(), "cluster");
    assert_eq!(CmdKind::Info.as_str(), "info");
    assert_eq!(CmdKind::Other.as_str(), "other");
}

#[test]
fn connection_error_kind_count_matches_variants() {
    assert_eq!(ConnectionErrorKind::COUNT, 4);
}

#[test]
fn connection_error_kind_labels() {
    assert_eq!(ConnectionErrorKind::Timeout.as_str(), "timeout");
    assert_eq!(
        ConnectionErrorKind::BufferOverflow.as_str(),
        "buffer_overflow"
    );
    assert_eq!(ConnectionErrorKind::Io.as_str(), "io");
    assert_eq!(ConnectionErrorKind::Panic.as_str(), "panic");
}

#[test]
fn server_phase_kind_labels() {
    assert_eq!(ServerPhaseKind::Starting.as_str(), "starting");
    assert_eq!(ServerPhaseKind::Serving.as_str(), "serving");
    assert_eq!(ServerPhaseKind::Propagating.as_str(), "propagating");
    assert_eq!(ServerPhaseKind::Draining.as_str(), "draining");
    assert_eq!(ServerPhaseKind::ForceClose.as_str(), "force_close");
    assert_eq!(ServerPhaseKind::Done.as_str(), "done");
}

#[test]
fn cmd_kind_repr_u8_is_sequential() {
    // Ensures enum-to-array-index mapping is correct
    assert_eq!(CmdKind::Get as usize, 0);
    assert_eq!(CmdKind::Other as usize, CmdKind::COUNT - 1);
}

// ---- Metrics (no-op handles without recorder) ------------------------

#[test]
fn get_returns_noop_handles_without_recorder() {
    // No recorder installed → all handles are no-ops.
    // This must not panic.
    let m = get();
    m.connections_total.increment(1);
    let active = connection_active_gauge(0);
    active.increment(1.0);
    active.decrement(1.0);
    m.connections_rejected.increment(1);
    m.connection_handoffs.increment(1);
    m.connection_zerocopy_flushes.increment(1);
    m.connection_zerocopy_flush_bytes.increment(16384);
    m.connection_error(ConnectionErrorKind::Io).increment(1);
    m.set_server_phase(ServerPhaseKind::Serving);
}

// ---- GaugeGuard ------------------------------------------------------

#[test]
fn gauge_guard_increments_and_decrements() {
    // With no recorder, gauge operations are no-ops but must not panic.
    let active = connection_active_gauge(0);
    {
        let _guard = GaugeGuard::new(active);
        // gauge incremented by 1.0 here (no-op without recorder)
    }
    // gauge decremented by 1.0 on drop (no-op without recorder)
}

#[test]
fn connection_active_gauge_is_labeled_by_thread() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let t0 = connection_active_gauge(0);
        let t3 = connection_active_gauge(3);
        let _a = GaugeGuard::new(t0);
        let _b = GaugeGuard::new(t3.clone());
        let _c = GaugeGuard::new(t3);
        // guards still alive: t0 = 1, t3 = 2
        let mut seen = Vec::new();
        for (key, _unit, _desc, value) in snapshotter.snapshot().into_vec() {
            let key = key.key();
            assert_eq!(key.name(), "connection.active");
            let thread = key
                .labels()
                .find(|l| l.key() == "thread")
                .map(|l| l.value().to_string())
                .expect("connection.active must carry a `thread` label");
            let DebugValue::Gauge(v) = value else {
                panic!("connection.active must be a gauge");
            };
            seen.push((thread, v.into_inner()));
        }
        seen.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(seen, vec![("0".to_string(), 1.0), ("3".to_string(), 2.0)]);
    });
}

// ---- CmdTimer --------------------------------------------------------

#[test]
fn cmd_timer_records_on_drop() {
    // CmdTimer records into the per-worker command accumulator on drop, so the
    // thread must be installed as a worker. With no recorder, publish is a no-op.
    // A mock clock keeps the test deterministic, and under Miri avoids quanta's
    // TSC calibration, which uses inline assembly Miri cannot execute.
    crate::data_plane::install();
    let (clock, mock) = quanta::Clock::mock();
    quanta::with_clock(&clock, || {
        let _timer = CmdTimer::new(CmdKind::Ping);
        mock.increment(std::time::Duration::from_micros(5));
    });
    // Timer recorded into the aggregator on drop without panicking.
}

// ---- UnderscorePrefix dot conversion ------------------------------------

#[test]
fn underscore_prefix_converts_dots_to_underscores() {
    let layer = UnderscorePrefixLayer::new("brr");
    // Simulate what the layer does by directly testing prefix_key_name
    let prefix = UnderscorePrefix {
        prefix: "brr".into(),
        inner: (),
    };

    let key_name = KeyName::from("command.duration_seconds");
    let prefixed = prefix.prefix_key_name(&key_name);
    assert_eq!(prefixed.as_str(), "brr_command_duration_seconds");

    let key_name = KeyName::from("rocksdb.block_cache.hit");
    let prefixed = prefix.prefix_key_name(&key_name);
    assert_eq!(prefixed.as_str(), "brr_rocksdb_block_cache_hit");

    // No dots — unchanged behavior
    let key_name = KeyName::from("connections_active");
    let prefixed = prefix.prefix_key_name(&key_name);
    assert_eq!(prefixed.as_str(), "brr_connections_active");

    // Suppress unused-variable warning for layer
    let _ = layer;
}

// ---- PROTOTYPE: prefix-layer behavior for content_store.* names ------
//
// Empirical proof for edge case H: the Prometheus recorder wraps everything in
// `UnderscorePrefix("brr")`. A base name that *already* embeds `brr_` (the old
// hardcoded `DownloadMetrics` names) double-prefixes; the fixed `content_store.*`
// base name surfaces correctly as `brr_content_store_*`.
#[test]
fn underscore_prefix_double_prefixes_a_brr_base_name() {
    use metrics_util::debugging::DebuggingRecorder;
    use metrics_util::layers::Layer;

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let prefixed = UnderscorePrefixLayer::new("brr").layer(recorder);

    metrics::with_local_recorder(&prefixed, || {
        // Fixed base name (what the prototype catalog emits):
        metrics::counter!("content_store.fetch_bytes_total").increment(1);
        // Old hardcoded base name (what brr-storage emits today):
        metrics::counter!("brr_content_store.fetch_bytes_total").increment(1);
    });

    let names: Vec<String> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .map(|(k, _, _, _)| k.key().name().to_string())
        .collect();

    assert!(
        names.contains(&"brr_content_store_fetch_bytes_total".to_string()),
        "fixed `content_store.*` base name should single-prefix; got {names:?}"
    );
    assert!(
        names.contains(&"brr_brr_content_store_fetch_bytes_total".to_string()),
        "old hardcoded `brr_content_store.*` base name double-prefixes; got {names:?}"
    );
}
