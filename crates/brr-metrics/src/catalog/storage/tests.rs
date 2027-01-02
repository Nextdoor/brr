use std::sync::{Arc, Mutex};

use metrics::GaugeFn;

use super::*;
use crate::testutil::{capture, counter, gauge, histogram, series};

/// Every outcome, phase and progress value reaches its own series.
#[test]
fn keyspace_update_metrics_record_their_own_series() {
    let recorded = capture(|| {
        let update = KeyspaceUpdateMetrics::new("ks");
        update.record_success();
        for (reason, times) in [
            (UpdateFailureReason::DownloadError, 2),
            (UpdateFailureReason::ChecksumMismatch, 3),
            (UpdateFailureReason::SstOpen, 4),
            (UpdateFailureReason::SlotRouting, 5),
            (UpdateFailureReason::DiskSpace, 6),
        ] {
            for _ in 0..times {
                update.record_failure(reason);
            }
        }
        update.phase_downloading().record(1.0);
        update.phase_ingesting().record(2.0);
        update.phase_activating().record(3.0);
        update.phase_cleanup().record(4.0);
        update.fetch_progress().begin_cycle(7, 700);
        update.fetch_progress().record_file_done(100);
        update.memory_usage().set(10, 20, 30);
    });
    let result = |result: &str, reason: &str| {
        format!("keyspace.update.result{{keyspace=ks,reason={reason},result={result}}}")
    };
    let phase = |phase: &str| {
        format!("keyspace.update.phase_duration_seconds{{keyspace=ks,phase={phase}}}")
    };
    let memory = |part: &str| format!("keyspace.memory_bytes{{component={part},keyspace=ks}}");
    let progress = |name: &str| format!("keyspace.update.{name}{{keyspace=ks}}");
    assert_eq!(
        recorded,
        series([
            (result("success", ""), counter(1)),
            (result("failure", "download_error"), counter(2)),
            (result("failure", "checksum_mismatch"), counter(3)),
            (result("failure", "sst_open"), counter(4)),
            (result("failure", "slot_routing"), counter(5)),
            (result("failure", "disk_space"), counter(6)),
            (phase("downloading"), histogram(&[1.0])),
            (phase("ingesting"), histogram(&[2.0])),
            (phase("activating"), histogram(&[3.0])),
            (phase("cleanup"), histogram(&[4.0])),
            (progress("files_expected"), gauge(7.0)),
            (progress("files_done"), gauge(1.0)),
            (progress("bytes_expected"), gauge(700.0)),
            (progress("bytes_done"), gauge(100.0)),
            (memory("index"), gauge(10.0)),
            (memory("bloom"), gauge(20.0)),
            (memory("dict"), gauge(30.0)),
        ])
    );
}

/// A gauge that logs each operation, for checking the order of writes.
struct LoggedGauge(&'static str, Arc<Mutex<Vec<String>>>);

impl LoggedGauge {
    fn log(&self, op: &str, value: f64) {
        self.1
            .lock()
            .unwrap()
            .push(format!("{} {op} {value}", self.0));
    }
}

impl GaugeFn for LoggedGauge {
    fn increment(&self, value: f64) {
        self.log("+=", value);
    }
    fn decrement(&self, value: f64) {
        self.log("-=", value);
    }
    fn set(&self, value: f64) {
        self.log("=", value);
    }
}

/// A new cycle zeroes what was done before it stamps what to expect, so a
/// scrape in between never sees more done than expected.
#[test]
fn a_new_fetch_cycle_zeroes_done_before_it_stamps_expected() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let logged = |name| Gauge::from_arc(Arc::new(LoggedGauge(name, Arc::clone(&log))));
    let progress = KeyspaceFetchProgress {
        files_expected: logged("files_expected"),
        files_done: logged("files_done"),
        bytes_expected: logged("bytes_expected"),
        bytes_done: logged("bytes_done"),
    };

    progress.begin_cycle(2, 300);
    let mut writes = std::mem::take(&mut *log.lock().unwrap());
    // The order within each pair is free.
    writes[..2].sort();
    writes[2..].sort();
    assert_eq!(
        writes,
        [
            "bytes_done = 0",
            "files_done = 0",
            "bytes_expected = 300",
            "files_expected = 2",
        ]
    );
}

#[test]
fn keyspace_warm_metrics_record_their_own_series() {
    let recorded = capture(|| {
        let warm = KeyspaceWarmMetrics::new("ks");
        // The budget is the last pass's, the advised bytes a running total.
        warm.set_budget(500);
        warm.set_budget(200);
        warm.record_advised(30);
        warm.record_advised(12);
        warm.record_duration(1.5);
        for (reason, times) in [
            (WarmSkipReason::Disabled, 1),
            (WarmSkipReason::DirectIo, 2),
            (WarmSkipReason::NotQueried, 3),
            (WarmSkipReason::NoBudget, 4),
            (WarmSkipReason::CachestatUnavailable, 5),
            (WarmSkipReason::Superseded, 6),
            (WarmSkipReason::Shutdown, 7),
        ] {
            for _ in 0..times {
                warm.record_skip(reason);
            }
        }
    });
    let skipped =
        |reason: &str| format!("keyspace.warm.skipped_total{{keyspace=ks,reason={reason}}}");
    let warm = |name: &str| format!("keyspace.warm.{name}{{keyspace=ks}}");
    assert_eq!(
        recorded,
        series([
            (warm("budget_bytes"), gauge(200.0)),
            (warm("advised_bytes_total"), counter(42)),
            (warm("duration_seconds"), histogram(&[1.5])),
            (skipped("disabled"), counter(1)),
            (skipped("direct_io"), counter(2)),
            (skipped("not_queried"), counter(3)),
            (skipped("no_budget"), counter(4)),
            (skipped("cachestat_unavailable"), counter(5)),
            (skipped("superseded"), counter(6)),
            (skipped("shutdown"), counter(7)),
        ])
    );
}

/// The handles the coordinator resolves per sample.
#[test]
fn coordinator_gauges_carry_their_names_and_labels() {
    let recorded = capture(|| {
        for (reason, seconds) in [
            (HeldBackReason::PendingRemoval, 1.0),
            (HeldBackReason::PendingBulkRemoval, 2.0),
            (HeldBackReason::Invalid, 3.0),
            (HeldBackReason::OverBudget, 4.0),
            (HeldBackReason::FailedToLoad, 5.0),
        ] {
            keyspace_held_back_seconds("ks", reason).set(seconds);
        }
        keyspace_manifest_age_seconds("ks").set(6.0);
        keyspace_manifest_overdue_seconds("ks").set(7.0);
        coordinator_keyspace_count().set(8.0);
        coordinator_up_to_date_age_seconds().set(9.0);
        coordinator_progress_age_seconds().set(10.0);
    });
    let held = |reason: &str| format!("keyspace.held_back_seconds{{keyspace=ks,reason={reason}}}");
    assert_eq!(
        recorded,
        series([
            (held("pending_removal"), gauge(1.0)),
            (held("pending_bulk_removal"), gauge(2.0)),
            (held("invalid"), gauge(3.0)),
            (held("over_budget"), gauge(4.0)),
            (held("failed_to_load"), gauge(5.0)),
            (
                "keyspace.manifest_age_seconds{keyspace=ks}".into(),
                gauge(6.0)
            ),
            (
                "keyspace.manifest_overdue_seconds{keyspace=ks}".into(),
                gauge(7.0)
            ),
            ("keyspace.count{}".into(), gauge(8.0)),
            ("coordinator.up_to_date_age_seconds{}".into(), gauge(9.0)),
            ("coordinator.progress_age_seconds{}".into(), gauge(10.0)),
        ])
    );
}

/// `Default` resolves real handles, like `new`.
#[test]
fn coordinator_metrics_default_resolves_every_series() {
    assert_eq!(
        capture(|| drop(CoordinatorMetrics::default())),
        capture(|| drop(CoordinatorMetrics::new()))
    );
}
