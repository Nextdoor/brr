use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Barrier};
use std::time::{Duration, Instant};

use brr_metrics::StallCause;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};

use super::{
    classify, parse_cpu_times, parse_schedstat, parse_softirqs, parse_task_name, parse_task_stat,
    CpuTimes, SchedStat, StallReport, StallWatch, Watchdog, HEARTBEAT_INTERVAL,
};

const THRESHOLD: Duration = Duration::from_millis(150);

#[test]
fn parses_schedstat() {
    assert_eq!(
        parse_schedstat("123456789 4567 89\n"),
        Some(SchedStat {
            on_cpu_ns: 123_456_789,
            wait_ns: 4567,
        })
    );
    assert_eq!(parse_schedstat(""), None);
}

#[test]
fn parses_task_stat_with_parens_in_comm() {
    let line = "4242 (brr (uring) 0) R 1 4242 4242 0 -1 4194368 1200 0 7 0 350 41 0 0 20 0 9 0 \
                100 0 0 18446744073709551615 0 0 0 0 0 0 0 0 0 0 0 0 17 3 0 0 0 0 0";
    let stat = parse_task_stat(line).expect("parses");
    assert_eq!(stat.state, 'R');
    assert_eq!(stat.minor_faults, 1200);
    assert_eq!(stat.major_faults, 7);
    assert_eq!(stat.utime, 350);
    assert_eq!(stat.stime, 41);
    assert_eq!(stat.processor, 3);
}

#[test]
fn parses_task_name_with_parens_in_it() {
    assert_eq!(
        parse_task_name("4242 (brr (uring) 0) R 1"),
        Some("brr (uring) 0")
    );
    assert_eq!(parse_task_name(") reversed ("), None);
    assert_eq!(parse_task_name("no name"), None);
}

#[test]
fn parses_per_cpu_lines_and_skips_the_total() {
    let text = "cpu  10 0 5 100 1 0 2 0 0 0\n\
                cpu0 4 0 2 50 1 0 1 0 0 0\n\
                cpu3 6 1 3 50 0 2 1 9 0 0\n\
                intr 12345 0 0\n";
    let cpus = parse_cpu_times(text);
    assert_eq!(cpus.len(), 2);
    assert_eq!(cpus[0].0, 0);
    assert_eq!(
        cpus[1],
        (
            3,
            CpuTimes {
                user: 6,
                nice: 1,
                system: 3,
                idle: 50,
                iowait: 0,
                irq: 2,
                softirq: 1,
                steal: 9,
            }
        )
    );
}

#[test]
fn parses_softirqs_by_cpu_column() {
    let text = "                    CPU0       CPU2\n\
                          HI:          0          1\n\
                       TIMER:        100        200\n\
                      NET_RX:         10       5000\n";
    let softirqs = parse_softirqs(text).expect("parses");
    assert_eq!(softirqs.cpus, vec![0, 2]);
    assert_eq!(
        softirqs.on_cpu(2),
        Some(vec![("HI", 1), ("TIMER", 200), ("NET_RX", 5000)])
    );
    assert_eq!(softirqs.on_cpu(1), None);
}

#[test]
fn classify_picks_the_dominant_share() {
    let ms = Duration::from_millis;
    assert_eq!(classify(ms(10), ms(280), ms(20)), StallCause::CpuWait);
    assert_eq!(classify(ms(250), ms(30), ms(20)), StallCause::Running);
    assert_eq!(classify(ms(5), ms(5), ms(300)), StallCause::Blocked);
}

struct Harness {
    watch: Option<Arc<StallWatch>>,
    reports: mpsc::Receiver<StallReport>,
    watchdog: std::thread::JoinHandle<()>,
}

impl Harness {
    fn start(threads: usize, threshold: Duration) -> Self {
        let watch = StallWatch::new(threads, threshold);
        let (tx, reports) = mpsc::channel();
        let for_watchdog = Arc::clone(&watch);
        let watchdog = std::thread::spawn(move || {
            Watchdog::new(for_watchdog).run(|report| {
                tx.send(report).expect("harness is listening");
            });
        });
        Self {
            watch: Some(watch),
            reports,
            watchdog,
        }
    }

    fn run_thread(&self, stall: impl FnOnce() + Send + 'static) {
        let watch = Arc::clone(self.watch.as_ref().expect("running"));
        std::thread::spawn(move || {
            let heartbeat = watch.register(0, None);
            beat_for(&heartbeat, Duration::from_millis(200));
            stall();
            beat_for(&heartbeat, Duration::from_millis(200));
        })
        .join()
        .expect("victim thread");
    }

    fn run_threads_together(&self, count: usize, stall: fn()) {
        let barrier = Arc::new(Barrier::new(count));
        let victims: Vec<_> = (0..count)
            .map(|thread| {
                let watch = Arc::clone(self.watch.as_ref().expect("running"));
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    let heartbeat = watch.register(thread, None);
                    beat_for(&heartbeat, Duration::from_millis(200));
                    stall();
                    beat_for(&heartbeat, Duration::from_millis(200));
                })
            })
            .collect();
        for victim in victims {
            victim.join().expect("victim thread");
        }
    }

    fn finish(mut self) -> Vec<StallReport> {
        drop(self.watch.take());
        self.watchdog
            .join()
            .expect("watchdog exits once the watch is dropped");
        self.reports.try_iter().collect()
    }
}

fn beat_for(heartbeat: &super::Heartbeat, duration: Duration) {
    let until = Instant::now() + duration;
    while Instant::now() < until {
        heartbeat.beat();
        std::thread::sleep(HEARTBEAT_INTERVAL);
    }
}

fn spin(duration: Duration) {
    let until = Instant::now() + duration;
    while Instant::now() < until {
        std::hint::spin_loop();
    }
}

#[test]
fn healthy_thread_reports_nothing() {
    let harness = Harness::start(1, THRESHOLD);
    harness.run_thread(|| {});
    assert!(harness.finish().is_empty());
}

#[test]
fn heartbeat_counts_late_beats_without_a_watchdog() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let watch = metrics::with_local_recorder(&recorder, || StallWatch::new(1, THRESHOLD));
    let heartbeat = watch.register(0, None);
    std::thread::sleep(Duration::from_millis(300));
    heartbeat.beat();
    heartbeat.beat();

    let mut stalls = None;
    let mut durations = Vec::new();
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        match (key.key().name(), value) {
            ("data_plane.stalls", DebugValue::Counter(count)) => stalls = Some(count),
            ("data_plane.stall_duration_seconds", DebugValue::Histogram(values)) => {
                durations = values;
            }
            _ => {}
        }
    }
    assert_eq!(stalls, Some(1));
    assert_eq!(durations.len(), 1, "{durations:?}");
    assert!(durations[0].0 >= 0.25, "{durations:?}");
}

#[test]
fn stalls_at_the_same_time_all_report_the_peak_count() {
    let harness = Harness::start(2, THRESHOLD);
    harness.run_threads_together(2, || std::thread::sleep(Duration::from_millis(400)));
    let reports = harness.finish();
    assert_eq!(reports.len(), 2, "{reports:?}");
    assert!(reports.iter().all(|r| r.concurrent == 2), "{reports:?}");
}

#[test]
#[cfg(target_os = "linux")]
fn busy_thread_is_reported_as_running() {
    let harness = Harness::start(1, THRESHOLD);
    harness.run_thread(|| spin(Duration::from_millis(300)));
    let reports = harness.finish();
    assert_eq!(reports.len(), 1, "{reports:?}");
    let report = &reports[0];
    assert_eq!(report.cause, StallCause::Running, "{report:?}");
    assert!(report.stall >= Duration::from_millis(250), "{report:?}");
    let accounting = report.accounting.expect("schedstat available");
    assert!(accounting.ran >= Duration::from_millis(200), "{report:?}");
    assert!(report.core.is_some(), "{report:?}");
}

#[test]
#[cfg(target_os = "linux")]
fn sleeping_thread_is_reported_as_blocked() {
    let harness = Harness::start(1, THRESHOLD);
    harness.run_thread(|| std::thread::sleep(Duration::from_millis(300)));
    let reports = harness.finish();
    assert_eq!(reports.len(), 1, "{reports:?}");
    let report = &reports[0];
    assert_eq!(report.cause, StallCause::Blocked, "{report:?}");
    assert!(report.stall >= Duration::from_millis(250), "{report:?}");
    assert!(report.states.sleeping > 0, "{report:?}");
}

#[test]
#[cfg(target_os = "linux")]
fn starved_thread_is_reported_as_waiting_for_cpu_with_the_thread_holding_it() {
    let Some(&cpu) = brr_storage::cpu::available_cpus().first() else {
        return;
    };
    let harness = Harness::start(1, THRESHOLD);
    harness.run_thread(move || {
        assert!(brr_storage::cpu::pin_to_cpu(cpu));
        let hogging = Arc::new(AtomicBool::new(true));
        let hog_flag = Arc::clone(&hogging);
        let hog = std::thread::Builder::new()
            .name("stall-hog".to_string())
            .spawn(move || {
                spin(Duration::from_millis(400));
                hog_flag.store(false, Ordering::Release);
            })
            .expect("spawn hog");
        set_idle_scheduling();
        while hogging.load(Ordering::Acquire) {
            std::hint::spin_loop();
        }
        hog.join().expect("hog thread");
    });
    let reports = harness.finish();
    assert!(
        reports.iter().any(|r| r.cause == StallCause::CpuWait
            && r.accounting
                .is_some_and(|a| a.waited >= Duration::from_millis(100))
            && r.own_runnable.iter().any(|(name, _)| name == "stall-hog")),
        "{reports:?}"
    );
}

#[cfg(target_os = "linux")]
fn set_idle_scheduling() {
    let param = libc::sched_param { sched_priority: 0 };
    #[allow(
        unsafe_code,
        reason = "libc has no safe wrapper for sched_setscheduler; param outlives the call"
    )]
    let rc = unsafe { libc::sched_setscheduler(0, libc::SCHED_IDLE, &raw const param) };
    assert_eq!(rc, 0, "SCHED_IDLE is allowed for unprivileged threads");
}
