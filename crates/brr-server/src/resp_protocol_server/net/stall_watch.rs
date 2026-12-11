use std::cell::Cell;
use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use brr_metrics::{StallCause, StallMetrics};
use brr_storage::cpu::pin_to_cpu;
use tracing::warn;

pub(crate) const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(10);
const CHECK_INTERVAL: Duration = Duration::from_millis(10);
const THREAD_SAMPLE_EVERY: u32 = 2;
const CORE_SAMPLE_EVERY: u32 = 10;
const THREAD_HISTORY: usize = 16;
const CORE_HISTORY: usize = 10;
const STILL_STALLED_AFTER: Duration = Duration::from_secs(5);
const LOG_BUDGET: u32 = 20;
const LOG_WINDOW: Duration = Duration::from_secs(60);
const OWN_RUNNABLE_SHOWN: usize = 5;

pub struct StallWatch {
    epoch: Instant,
    threshold: Duration,
    metrics: StallMetrics,
    slots: Box<[Slot]>,
}

struct Slot {
    tid: AtomicI32,
    cpu: AtomicI32,
    beat_ns: AtomicU64,
}

impl StallWatch {
    pub fn new(threads: usize, threshold: Duration) -> Arc<Self> {
        Arc::new(Self {
            epoch: Instant::now(),
            threshold,
            metrics: StallMetrics::new(),
            slots: (0..threads)
                .map(|_| Slot {
                    tid: AtomicI32::new(0),
                    cpu: AtomicI32::new(-1),
                    beat_ns: AtomicU64::new(0),
                })
                .collect(),
        })
    }

    pub fn register(self: &Arc<Self>, thread: usize, cpu: Option<usize>) -> Heartbeat {
        let slot = &self.slots[thread];
        slot.tid.store(current_tid(), Ordering::Relaxed);
        slot.cpu.store(
            cpu.and_then(|c| i32::try_from(c).ok()).unwrap_or(-1),
            Ordering::Relaxed,
        );
        let heartbeat = Heartbeat {
            watch: Arc::clone(self),
            thread,
            last_ns: Cell::new(self.now_ns()),
        };
        heartbeat.beat();
        heartbeat
    }

    fn now_ns(&self) -> u64 {
        nanos(self.epoch.elapsed())
    }
}

pub struct Heartbeat {
    watch: Arc<StallWatch>,
    thread: usize,
    last_ns: Cell<u64>,
}

impl Heartbeat {
    pub fn beat(&self) {
        let now = self.watch.now_ns().max(1);
        let late = now
            .saturating_sub(self.last_ns.replace(now))
            .saturating_sub(nanos(HEARTBEAT_INTERVAL));
        if late > nanos(self.watch.threshold) {
            self.watch
                .metrics
                .record_stall(Duration::from_nanos(late).as_secs_f64());
        }
        self.watch.slots[self.thread]
            .beat_ns
            .store(now, Ordering::Release);
    }
}

impl Drop for Heartbeat {
    fn drop(&mut self) {
        self.watch.slots[self.thread]
            .beat_ns
            .store(0, Ordering::Release);
    }
}

pub fn spawn_watchdog(
    watch: Arc<StallWatch>,
    background_cpu: Option<usize>,
) -> std::io::Result<JoinHandle<()>> {
    crate::threading::spawn_data_plane_thread("brr-stall-watch".to_string(), move || {
        if let Some(cpu) = background_cpu {
            if !pin_to_cpu(cpu) {
                warn!("stall watch: failed to pin to CPU {cpu}");
            }
        }
        let metrics = watch.metrics.clone();
        let mut log = LogBudget::default();
        Watchdog::new(watch).run(|report| {
            metrics.record_cause(report.cause);
            log.emit(&report);
        });
    })
}

#[derive(Debug)]
pub(crate) struct StallReport {
    pub thread: usize,
    pub tid: i32,
    pub cpu: Option<usize>,
    pub stall: Duration,
    pub cause: StallCause,
    pub accounting: Option<ThreadAccounting>,
    pub task: Option<TaskDelta>,
    pub states: StateCounts,
    pub wchan: Option<String>,
    pub concurrent: usize,
    pub own_runnable: Vec<(String, u32)>,
    pub own_scans: u32,
    pub core: Option<CoreReport>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ThreadAccounting {
    pub window: Duration,
    pub ran: Duration,
    pub waited: Duration,
    pub off_cpu: Duration,
}

impl ThreadAccounting {
    fn between(before: ThreadSample, after: ThreadSample) -> Self {
        let window = Duration::from_nanos(after.at_ns.saturating_sub(before.at_ns));
        let ran =
            Duration::from_nanos(after.sched.on_cpu_ns.saturating_sub(before.sched.on_cpu_ns));
        let waited = Duration::from_nanos(after.sched.wait_ns.saturating_sub(before.sched.wait_ns));
        Self {
            window,
            ran,
            waited,
            off_cpu: window.saturating_sub(ran).saturating_sub(waited),
        }
    }
}

pub(crate) fn classify(ran: Duration, waited: Duration, off_cpu: Duration) -> StallCause {
    if waited >= ran && waited >= off_cpu {
        StallCause::CpuWait
    } else if ran >= off_cpu {
        StallCause::Running
    } else {
        StallCause::Blocked
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct TaskDelta {
    pub user: Duration,
    pub system: Duration,
    pub minor_faults: u64,
    pub major_faults: u64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StateCounts {
    pub running: u32,
    pub disk: u32,
    pub sleeping: u32,
    pub other: u32,
}

impl StateCounts {
    fn add(&mut self, state: char) {
        match state {
            'R' => self.running += 1,
            'D' => self.disk += 1,
            'S' => self.sleeping += 1,
            _ => self.other += 1,
        }
    }
}

impl fmt::Display for StateCounts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "R:{} D:{} S:{} other:{}",
            self.running, self.disk, self.sleeping, self.other
        )
    }
}

#[derive(Debug)]
pub(crate) struct CoreReport {
    pub cpu: usize,
    pub window: Duration,
    pub user: Duration,
    pub nice: Duration,
    pub system: Duration,
    pub idle: Duration,
    pub iowait: Duration,
    pub irq: Duration,
    pub softirq: Duration,
    pub steal: Duration,
    pub softirqs: Vec<(String, u64)>,
}

impl fmt::Display for CoreReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "cpu={} window={}ms user={}ms nice={}ms system={}ms irq={}ms softirq={}ms steal={}ms iowait={}ms idle={}ms",
            self.cpu,
            ms(self.window),
            ms(self.user),
            ms(self.nice),
            ms(self.system),
            ms(self.irq),
            ms(self.softirq),
            ms(self.steal),
            ms(self.iowait),
            ms(self.idle),
        )?;
        for (name, count) in &self.softirqs {
            write!(f, " {name}={count}")?;
        }
        Ok(())
    }
}

pub(crate) struct Watchdog {
    watch: Arc<StallWatch>,
    stalls: Vec<Option<Stall>>,
    thread_history: Vec<VecDeque<ThreadSample>>,
    core_history: VecDeque<Arc<CoreSample>>,
    checks: u32,
}

impl Watchdog {
    pub(crate) fn new(watch: Arc<StallWatch>) -> Self {
        let threads = watch.slots.len();
        Self {
            watch,
            stalls: (0..threads).map(|_| None).collect(),
            thread_history: vec![VecDeque::with_capacity(THREAD_HISTORY); threads],
            core_history: VecDeque::with_capacity(CORE_HISTORY),
            checks: 0,
        }
    }

    pub(crate) fn run(mut self, mut sink: impl FnMut(StallReport)) {
        while Arc::strong_count(&self.watch) > 1 {
            self.check(&mut sink);
            std::thread::sleep(CHECK_INTERVAL);
        }
    }

    fn check(&mut self, sink: &mut impl FnMut(StallReport)) {
        let sample_threads = self.checks.is_multiple_of(THREAD_SAMPLE_EVERY);
        let sample_cores = self.checks.is_multiple_of(CORE_SAMPLE_EVERY);
        self.checks = self.checks.wrapping_add(1);
        let now = self.watch.now_ns();
        let late_after = nanos(HEARTBEAT_INTERVAL + self.watch.threshold);

        if sample_cores
            && self
                .watch
                .slots
                .iter()
                .any(|slot| slot.beat_ns.load(Ordering::Relaxed) != 0)
        {
            push_bounded(
                &mut self.core_history,
                CORE_HISTORY,
                Arc::new(CoreSample::read(now)),
            );
        }

        for index in 0..self.stalls.len() {
            let slot = &self.watch.slots[index];
            let beat = slot.beat_ns.load(Ordering::Acquire);
            let tid = slot.tid.load(Ordering::Relaxed);
            if sample_threads && beat != 0 {
                if let Some(sched) = read_schedstat(tid) {
                    push_bounded(
                        &mut self.thread_history[index],
                        THREAD_HISTORY,
                        ThreadSample { at_ns: now, sched },
                    );
                }
            }

            match self.stalls[index].take() {
                None => {
                    if beat != 0 && now.saturating_sub(beat) > late_after {
                        let stall = self.begin(index, tid, beat, now);
                        self.stalls[index] = Some(stall);
                    }
                }
                Some(mut stall) if beat == stall.last_beat_ns => {
                    stall.observe(index, now, sample_threads);
                    self.stalls[index] = Some(stall);
                }
                Some(stall) => {
                    if beat != 0 {
                        sink(stall.finish(index, beat, now));
                    }
                }
            }
        }

        let open = self.stalls.iter().flatten().count();
        for stall in self.stalls.iter_mut().flatten() {
            stall.concurrent = stall.concurrent.max(open);
        }
    }

    fn begin(&self, index: usize, tid: i32, beat: u64, now: u64) -> Stall {
        let pinned = usize::try_from(self.watch.slots[index].cpu.load(Ordering::Relaxed)).ok();
        let task = read_task_stat(tid);
        let mut states = StateCounts::default();
        if let Some(task) = task {
            states.add(task.state);
        }
        let history = &self.thread_history[index];
        let mut stall = Stall {
            tid,
            cpu: pinned.or_else(|| task.map(|t| t.processor)),
            last_beat_ns: beat,
            concurrent: 1,
            own_runnable: Vec::new(),
            own_scans: 0,
            thread_before: history
                .iter()
                .rev()
                .find(|s| s.at_ns <= beat)
                .or_else(|| history.front())
                .copied(),
            core_before: self
                .core_history
                .iter()
                .rev()
                .find(|s| s.at_ns <= beat)
                .or_else(|| self.core_history.front())
                .cloned(),
            task_before: task,
            states,
            wchan: None,
            announced: now.saturating_sub(beat) >= nanos(STILL_STALLED_AFTER),
        };
        stall.scan_own();
        stall
    }
}

struct Stall {
    tid: i32,
    cpu: Option<usize>,
    last_beat_ns: u64,
    concurrent: usize,
    own_runnable: Vec<(String, u32)>,
    own_scans: u32,
    thread_before: Option<ThreadSample>,
    core_before: Option<Arc<CoreSample>>,
    task_before: Option<TaskStat>,
    states: StateCounts,
    wchan: Option<String>,
    announced: bool,
}

impl Stall {
    fn observe(&mut self, thread: usize, now: u64, scan: bool) {
        if let Some(task) = read_task_stat(self.tid) {
            self.states.add(task.state);
            if task.state != 'R' && self.wchan.is_none() {
                self.wchan = read_wchan(self.tid);
            }
        }
        if scan {
            self.scan_own();
        }
        let stalled = Duration::from_nanos(now.saturating_sub(self.last_beat_ns));
        if !self.announced && stalled >= STILL_STALLED_AFTER {
            self.announced = true;
            warn!(
                thread,
                tid = self.tid,
                stalled_ms = ms(stalled),
                states = %self.states,
                wchan = self.wchan.as_deref().unwrap_or("-"),
                "data-plane thread still stalled"
            );
        }
    }

    fn scan_own(&mut self) {
        let Some(cpu) = self.cpu.filter(|_| !self.announced) else {
            return;
        };
        self.own_scans += 1;
        for name in runnable_on(cpu, [self.tid, current_tid()]) {
            match self.own_runnable.iter_mut().find(|(seen, _)| *seen == name) {
                Some((_, count)) => *count += 1,
                None => self.own_runnable.push((name, 1)),
            }
        }
    }

    fn finish(self, thread: usize, beat: u64, now: u64) -> StallReport {
        let stall = Duration::from_nanos(
            beat.saturating_sub(self.last_beat_ns)
                .saturating_sub(nanos(HEARTBEAT_INTERVAL)),
        );
        let after = read_schedstat(self.tid).map(|sched| ThreadSample { at_ns: now, sched });
        let accounting = self
            .thread_before
            .zip(after)
            .map(|(before, after)| ThreadAccounting::between(before, after));
        let cause = accounting.map_or(StallCause::Blocked, |a| {
            classify(a.ran, a.waited, a.off_cpu)
        });
        let task = self
            .task_before
            .zip(read_task_stat(self.tid))
            .map(|(before, after)| TaskDelta {
                user: ticks(after.utime.saturating_sub(before.utime)),
                system: ticks(after.stime.saturating_sub(before.stime)),
                minor_faults: after.minor_faults.saturating_sub(before.minor_faults),
                major_faults: after.major_faults.saturating_sub(before.major_faults),
            });
        let core = self
            .cpu
            .zip(self.core_before)
            .and_then(|(cpu, before)| core_report(&before, &CoreSample::read(now), cpu));
        let mut own_runnable = self.own_runnable;
        own_runnable.sort_by_key(|(_, count)| std::cmp::Reverse(*count));
        own_runnable.truncate(OWN_RUNNABLE_SHOWN);
        StallReport {
            thread,
            tid: self.tid,
            cpu: self.cpu,
            stall,
            cause,
            accounting,
            task,
            states: self.states,
            wchan: self.wchan,
            concurrent: self.concurrent,
            own_runnable,
            own_scans: self.own_scans,
            core,
        }
    }
}

#[derive(Default)]
struct LogBudget {
    window_start: Option<Instant>,
    used: u32,
    suppressed: u64,
}

impl LogBudget {
    fn emit(&mut self, r: &StallReport) {
        let now = Instant::now();
        if self
            .window_start
            .is_none_or(|start| now.duration_since(start) >= LOG_WINDOW)
        {
            self.window_start = Some(now);
            self.used = 0;
        }
        if self.used >= LOG_BUDGET {
            self.suppressed += 1;
            return;
        }
        self.used += 1;
        let suppressed = std::mem::take(&mut self.suppressed);
        let accounting = r.accounting;
        let task = r.task;
        warn!(
            thread = r.thread,
            tid = r.tid,
            cpu = r.cpu.map_or(-1, |c| i64::try_from(c).unwrap_or(-1)),
            stall_ms = ms(r.stall),
            cause = r.cause.as_str(),
            waited_ms = accounting.map_or(0, |a| ms(a.waited)),
            ran_ms = accounting.map_or(0, |a| ms(a.ran)),
            off_cpu_ms = accounting.map_or(0, |a| ms(a.off_cpu)),
            window_ms = accounting.map_or(0, |a| ms(a.window)),
            user_ms = task.map_or(0, |t| ms(t.user)),
            system_ms = task.map_or(0, |t| ms(t.system)),
            minor_faults = task.map_or(0, |t| t.minor_faults),
            major_faults = task.map_or(0, |t| t.major_faults),
            states = %r.states,
            wchan = r.wchan.as_deref().unwrap_or("-"),
            concurrent = r.concurrent,
            own_runnable = %own_runnable_text(&r.own_runnable),
            own_scans = r.own_scans,
            core = %r.core.as_ref().map_or_else(|| "-".to_string(), ToString::to_string),
            suppressed,
            "data-plane thread stalled"
        );
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SchedStat {
    pub on_cpu_ns: u64,
    pub wait_ns: u64,
}

#[derive(Debug, Clone, Copy)]
struct ThreadSample {
    at_ns: u64,
    sched: SchedStat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TaskStat {
    pub state: char,
    pub minor_faults: u64,
    pub major_faults: u64,
    pub utime: u64,
    pub stime: u64,
    pub processor: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct CpuTimes {
    pub user: u64,
    pub nice: u64,
    pub system: u64,
    pub idle: u64,
    pub iowait: u64,
    pub irq: u64,
    pub softirq: u64,
    pub steal: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Softirqs {
    pub cpus: Vec<usize>,
    pub rows: Vec<(String, Vec<u64>)>,
}

impl Softirqs {
    fn on_cpu(&self, cpu: usize) -> Option<Vec<(&str, u64)>> {
        let column = self.cpus.iter().position(|&c| c == cpu)?;
        Some(
            self.rows
                .iter()
                .filter_map(|(name, counts)| Some((name.as_str(), *counts.get(column)?)))
                .collect(),
        )
    }
}

struct CoreSample {
    at_ns: u64,
    cpus: Vec<(usize, CpuTimes)>,
    softirqs: Option<Softirqs>,
}

impl CoreSample {
    fn read(at_ns: u64) -> Self {
        Self {
            at_ns,
            cpus: std::fs::read_to_string("/proc/stat")
                .map(|text| parse_cpu_times(&text))
                .unwrap_or_default(),
            softirqs: std::fs::read_to_string("/proc/softirqs")
                .ok()
                .and_then(|text| parse_softirqs(&text)),
        }
    }

    fn cpu(&self, cpu: usize) -> Option<CpuTimes> {
        self.cpus
            .iter()
            .find(|(c, _)| *c == cpu)
            .map(|(_, times)| *times)
    }
}

fn core_report(before: &CoreSample, after: &CoreSample, cpu: usize) -> Option<CoreReport> {
    let b = before.cpu(cpu)?;
    let a = after.cpu(cpu)?;
    let mut softirqs = match (
        before.softirqs.as_ref().and_then(|s| s.on_cpu(cpu)),
        after.softirqs.as_ref().and_then(|s| s.on_cpu(cpu)),
    ) {
        (Some(before), Some(after)) => after
            .into_iter()
            .filter_map(|(name, count)| {
                let prior = before
                    .iter()
                    .find(|(n, _)| *n == name)
                    .map_or(0, |(_, c)| *c);
                let delta = count.saturating_sub(prior);
                (delta > 0).then(|| (name.to_string(), delta))
            })
            .collect(),
        _ => Vec::new(),
    };
    softirqs.sort_by_key(|(_, count)| std::cmp::Reverse(*count));
    Some(CoreReport {
        cpu,
        window: Duration::from_nanos(after.at_ns.saturating_sub(before.at_ns)),
        user: ticks(a.user.saturating_sub(b.user)),
        nice: ticks(a.nice.saturating_sub(b.nice)),
        system: ticks(a.system.saturating_sub(b.system)),
        idle: ticks(a.idle.saturating_sub(b.idle)),
        iowait: ticks(a.iowait.saturating_sub(b.iowait)),
        irq: ticks(a.irq.saturating_sub(b.irq)),
        softirq: ticks(a.softirq.saturating_sub(b.softirq)),
        steal: ticks(a.steal.saturating_sub(b.steal)),
        softirqs,
    })
}

pub(crate) fn parse_schedstat(text: &str) -> Option<SchedStat> {
    let mut fields = text.split_whitespace();
    Some(SchedStat {
        on_cpu_ns: fields.next()?.parse().ok()?,
        wait_ns: fields.next()?.parse().ok()?,
    })
}

pub(crate) fn parse_task_stat(text: &str) -> Option<TaskStat> {
    let after_comm = &text[text.rfind(')')? + 1..];
    let fields: Vec<&str> = after_comm.split_whitespace().collect();
    Some(TaskStat {
        state: fields.first()?.chars().next()?,
        minor_faults: fields.get(7)?.parse().ok()?,
        major_faults: fields.get(9)?.parse().ok()?,
        utime: fields.get(11)?.parse().ok()?,
        stime: fields.get(12)?.parse().ok()?,
        processor: fields.get(36)?.parse().ok()?,
    })
}

pub(crate) fn parse_cpu_times(text: &str) -> Vec<(usize, CpuTimes)> {
    text.lines()
        .filter_map(|line| {
            let (id, rest) = line.strip_prefix("cpu")?.split_once(' ')?;
            let cpu = id.parse().ok()?;
            let v: Vec<u64> = rest
                .split_whitespace()
                .map(|f| f.parse().unwrap_or(0))
                .collect();
            (v.len() >= 8).then(|| {
                (
                    cpu,
                    CpuTimes {
                        user: v[0],
                        nice: v[1],
                        system: v[2],
                        idle: v[3],
                        iowait: v[4],
                        irq: v[5],
                        softirq: v[6],
                        steal: v[7],
                    },
                )
            })
        })
        .collect()
}

pub(crate) fn parse_softirqs(text: &str) -> Option<Softirqs> {
    let mut lines = text.lines();
    let cpus = lines
        .next()?
        .split_whitespace()
        .filter_map(|c| c.strip_prefix("CPU")?.parse().ok())
        .collect();
    let rows = lines
        .filter_map(|line| {
            let (name, counts) = line.split_once(':')?;
            Some((
                name.trim().to_string(),
                counts
                    .split_whitespace()
                    .map(|c| c.parse().unwrap_or(0))
                    .collect(),
            ))
        })
        .collect();
    Some(Softirqs { cpus, rows })
}

fn read_schedstat(tid: i32) -> Option<SchedStat> {
    parse_schedstat(&std::fs::read_to_string(format!("/proc/self/task/{tid}/schedstat")).ok()?)
}

fn read_task_stat(tid: i32) -> Option<TaskStat> {
    parse_task_stat(&std::fs::read_to_string(format!("/proc/self/task/{tid}/stat")).ok()?)
}

pub(crate) fn parse_task_name(text: &str) -> Option<&str> {
    text.get(text.find('(')? + 1..text.rfind(')')?)
}

fn runnable_on(cpu: usize, skip: [i32; 2]) -> Vec<String> {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return Vec::new();
    };
    tasks
        .filter_map(|entry| {
            let tid: i32 = entry.ok()?.file_name().to_str()?.parse().ok()?;
            if skip.contains(&tid) {
                return None;
            }
            let text = std::fs::read_to_string(format!("/proc/self/task/{tid}/stat")).ok()?;
            let stat = parse_task_stat(&text)?;
            if stat.state != 'R' || stat.processor != cpu {
                return None;
            }
            parse_task_name(&text).map(str::to_string)
        })
        .collect()
}

fn own_runnable_text(own_runnable: &[(String, u32)]) -> String {
    if own_runnable.is_empty() {
        return "-".to_string();
    }
    own_runnable
        .iter()
        .map(|(name, count)| format!("{name}={count}"))
        .collect::<Vec<_>>()
        .join(" ")
}

fn read_wchan(tid: i32) -> Option<String> {
    let wchan = std::fs::read_to_string(format!("/proc/self/task/{tid}/wchan")).ok()?;
    let wchan = wchan.trim();
    (!wchan.is_empty() && wchan != "0").then(|| wchan.to_string())
}

fn push_bounded<T>(queue: &mut VecDeque<T>, capacity: usize, item: T) {
    if queue.len() == capacity {
        queue.pop_front();
    }
    queue.push_back(item);
}

fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

fn ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

fn ticks(count: u64) -> Duration {
    Duration::from_millis(count.saturating_mul(1000) / clock_ticks_per_second())
}

#[cfg(target_os = "linux")]
fn clock_ticks_per_second() -> u64 {
    rustix::param::clock_ticks_per_second().max(1)
}

#[cfg(not(target_os = "linux"))]
fn clock_ticks_per_second() -> u64 {
    100
}

#[cfg(target_os = "linux")]
fn current_tid() -> i32 {
    rustix::thread::gettid().as_raw_nonzero().get()
}

#[cfg(not(target_os = "linux"))]
fn current_tid() -> i32 {
    0
}

#[cfg(test)]
mod tests;
