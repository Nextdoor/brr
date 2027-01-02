use std::collections::BTreeSet;

use metrics_util::layers::Layer;
use metrics_util::MetricKind;

use super::*;
use crate::testutil::{capture, counter, gauge, histogram, series, TestRecorder, Value};

// ---- Metrics handles -------------------------------------------------

/// Before `init` the handles exist and recording into them does nothing.
#[test]
fn get_returns_noop_handles_without_recorder() {
    let m = get();
    m.connections_total.increment(1);
    m.connection_error(ConnectionErrorKind::Io).increment(1);
    m.set_server_phase(ServerPhaseKind::Serving);
    assert!(std::ptr::eq(m, get()), "the handles are resolved once");
}

const PHASES: [(ServerPhaseKind, &str); 6] = [
    (ServerPhaseKind::Starting, "starting"),
    (ServerPhaseKind::Serving, "serving"),
    (ServerPhaseKind::Propagating, "propagating"),
    (ServerPhaseKind::Draining, "draining"),
    (ServerPhaseKind::ForceClose, "force_close"),
    (ServerPhaseKind::Done, "done"),
];

#[test]
fn each_handle_records_its_own_series() {
    let recorded = capture(|| {
        let m = Metrics::resolve();
        m.connections_total.increment(1);
        m.connections_rejected.increment(2);
        m.connection_handoffs.increment(3);
        m.connection_zerocopy_flushes.increment(4);
        m.connection_zerocopy_flush_bytes.increment(5);
        m.connection_flushes.increment(6);
        m.connection_read_cycles.increment(7);
        m.connection_error(ConnectionErrorKind::Timeout)
            .increment(8);
        m.connection_error(ConnectionErrorKind::BufferOverflow)
            .increment(9);
        m.connection_error(ConnectionErrorKind::Io).increment(10);
        m.connection_error(ConnectionErrorKind::Panic).increment(11);
    });
    let mut expected = series([
        ("connection.accepted{}", counter(1)),
        ("connection.rejected{}", counter(2)),
        ("connection.handoff{}", counter(3)),
        ("connection.zerocopy_flushes{}", counter(4)),
        ("connection.zerocopy_flush_bytes{}", counter(5)),
        ("connection.flushes{}", counter(6)),
        ("connection.read_cycles{}", counter(7)),
        ("connection.error{kind=timeout}", counter(8)),
        ("connection.error{kind=buffer_overflow}", counter(9)),
        ("connection.error{kind=io}", counter(10)),
        ("connection.error{kind=panic}", counter(11)),
    ]);
    for (_, label) in PHASES {
        expected.insert(format!("server.phase{{phase={label}}}"), gauge(0.0));
    }
    assert_eq!(recorded, expected);
}

/// Exactly the current phase reads 1, whichever phase came before it.
#[test]
fn server_phase_is_one_hot() {
    assert_eq!(PHASES.len(), ServerPhaseKind::COUNT);
    for (before, _) in PHASES {
        for (current, current_label) in PHASES {
            let mut recorded = capture(|| {
                let m = Metrics::resolve();
                m.set_server_phase(before);
                m.set_server_phase(current);
            });
            recorded.retain(|name, _| name.starts_with("server.phase"));
            let expected = PHASES.map(|(_, label)| {
                let value = f64::from(u8::from(label == current_label));
                (format!("server.phase{{phase={label}}}"), gauge(value))
            });
            assert_eq!(recorded, series(expected));
        }
    }
}

// ---- GaugeGuard ------------------------------------------------------

/// A guard holds its own thread's gauge at +1 and takes it back on drop.
#[test]
fn gauge_guard_counts_while_held() {
    let recorder = TestRecorder::default();
    let active = |idle: f64, busy: f64| {
        series([
            ("connection.active{thread=0}", gauge(idle)),
            ("connection.active{thread=3}", gauge(busy)),
        ])
    };
    metrics::with_local_recorder(&recorder, || {
        let idle = GaugeGuard::new(connection_active_gauge(0));
        let busy = connection_active_gauge(3);
        let first = GaugeGuard::new(busy.clone());
        let second = GaugeGuard::new(busy);
        assert_eq!(recorder.series(), active(1.0, 2.0));
        drop(first);
        assert_eq!(recorder.series(), active(1.0, 1.0));
        drop(idle);
        assert_eq!(recorder.series(), active(0.0, 1.0));
        drop(second);
        assert_eq!(recorder.series(), active(0.0, 0.0));
    });
}

// ---- Prometheus prefix layer -----------------------------------------

/// The layer renames a metric and passes everything else through: its type,
/// labels (dots included), value, unit and description.
#[test]
fn underscore_prefix_changes_only_the_name() {
    let prefixed = UnderscorePrefixLayer::new("brr").layer(TestRecorder::default());
    metrics::with_local_recorder(&prefixed, || {
        metrics::describe_counter!("a.b_c.total", Unit::Bytes, "a counter");
        metrics::describe_gauge!("plain", "a gauge");
        metrics::describe_histogram!("x.y.z", Unit::Seconds, "a histogram");
        metrics::counter!("a.b_c.total", "l.k" => "v.w").increment(3);
        metrics::gauge!("plain", "l" => "g").set(1.5);
        metrics::histogram!("x.y.z", "l" => "h").record(2.5);
    });

    assert_eq!(
        prefixed.inner.series(),
        series([
            ("brr_a_b_c_total{l.k=v.w}", counter(3)),
            ("brr_plain{l=g}", gauge(1.5)),
            ("brr_x_y_z{l=h}", histogram(&[2.5])),
        ])
    );
    let described = [
        (
            MetricKind::Counter,
            "brr_a_b_c_total",
            Some(Unit::Bytes),
            "a counter",
        ),
        (MetricKind::Gauge, "brr_plain", None, "a gauge"),
        (
            MetricKind::Histogram,
            "brr_x_y_z",
            Some(Unit::Seconds),
            "a histogram",
        ),
    ]
    .map(|(kind, name, unit, text)| ((kind, name.to_string()), (unit, text.to_string())));
    assert_eq!(prefixed.inner.descriptions(), described.into());
}

// ---- Descriptions ----------------------------------------------------

/// Every metric the catalog registers is described once, under the same name
/// and type, and the reverse. The constructors are listed by hand: a described
/// metric whose constructor is missing below fails, but one that is missing
/// both its description and its entry here goes unnoticed.
#[test]
fn registered_and_described_metrics_are_the_same() {
    let recorder = TestRecorder::default();
    metrics::with_local_recorder(&recorder, || {
        describe_all();
        Metrics::resolve();
        drop(connection_active_gauge(0));
        catalog::DataPlaneAggregatorShared::default();
        KeyspaceAccessMetrics::new("described");
        StallMetrics::new();
        download::DownloadMetrics::new();
        storage::KeyspaceUpdateMetrics::new("ks");
        storage::KeyspaceWarmMetrics::new("ks");
        storage::CoordinatorMetrics::new();
        drop(storage::keyspace_cleanup_retries("ks"));
        drop(storage::keyspace_held_back_seconds(
            "ks",
            storage::HeldBackReason::Invalid,
        ));
        drop(storage::keyspace_manifest_age_seconds("ks"));
        drop(storage::keyspace_manifest_overdue_seconds("ks"));
        drop(storage::coordinator_keyspace_count());
        drop(storage::coordinator_up_to_date_age_seconds());
        drop(storage::coordinator_progress_age_seconds());
    });
    let registered: BTreeSet<_> = recorder
        .series()
        .into_iter()
        .map(|(series, value)| {
            let kind = match value {
                Value::Counter(_) => MetricKind::Counter,
                Value::Gauge(_) => MetricKind::Gauge,
                Value::Histogram(_) => MetricKind::Histogram,
            };
            let (name, _) = series.split_once('{').expect("name{labels}");
            (kind, name.to_string())
        })
        .collect();

    let descriptions = recorder.descriptions();
    for (metric, (_, text)) in &descriptions {
        assert!(!text.is_empty(), "{metric:?}");
    }
    let mut described: BTreeSet<_> = descriptions.into_keys().collect();
    // Reserved: described, but nothing emits it yet.
    assert!(described.remove(&(MetricKind::Gauge, "cache.capacity_bytes".into())));
    assert_eq!(registered, described);

    // The exporters add the prefix, so a name that has it would get two.
    for (_, name) in &registered {
        assert!(!name.starts_with("brr"), "{name}");
    }
}

// ---- DogStatsD configuration -----------------------------------------

#[test]
#[should_panic(expected = "valid DogStatsD address")]
fn an_invalid_dogstatsd_address_panics() {
    let config = DogstatsdInit {
        address: "no-port".to_string(),
        prefix: None,
        entity_id: None,
    };
    drop(build_dogstatsd(&config, &[]));
}
