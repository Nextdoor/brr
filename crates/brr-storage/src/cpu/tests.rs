use super::*;
use std::io::Write;

fn write_temp_file(dir: &tempfile::TempDir, name: &str, content: &str) -> std::path::PathBuf {
    let path = dir.path().join(name);
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(content.as_bytes()).unwrap();
    path
}

#[test]
fn test_cgroup_v2_with_limit() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = write_temp_file(&dir, "cpu.max", "200000 100000\n");
    let v1_q = dir.path().join("missing_quota");
    let v1_p = dir.path().join("missing_period");

    let limit = detect_cpu_limit_from_paths(&v2, &v1_q, &v1_p).unwrap();
    assert_eq!(limit.cores, 2);
    assert_eq!(limit.source, CpuSource::CgroupV2);
}

#[test]
fn test_cgroup_v2_fractional_rounds_down_to_integer() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = write_temp_file(&dir, "cpu.max", "150000 100000\n");
    let v1_q = dir.path().join("missing_quota");
    let v1_p = dir.path().join("missing_period");

    let limit = detect_cpu_limit_from_paths(&v2, &v1_q, &v1_p).unwrap();
    assert_eq!(limit.cores, 1);
    assert_eq!(limit.source, CpuSource::CgroupV2);
}

#[test]
fn test_cgroup_v2_below_one_core_rounds_up_to_one() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = write_temp_file(&dir, "cpu.max", "50000 100000\n");
    let missing = dir.path().join("missing");

    let limit = detect_cpu_limit_from_paths(&v2, &missing, &missing).unwrap();
    assert_eq!(limit.cores, 1);
    assert_eq!(limit.source, CpuSource::CgroupV2);
}

#[test]
fn test_cgroup_v1_below_one_core_rounds_up_to_one() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing");
    let v1_q = write_temp_file(&dir, "cpu.cfs_quota_us", "50000\n");
    let v1_p = write_temp_file(&dir, "cpu.cfs_period_us", "100000\n");

    let limit = detect_cpu_limit_from_paths(&missing, &v1_q, &v1_p).unwrap();
    assert_eq!(limit.cores, 1);
    assert_eq!(limit.source, CpuSource::CgroupV1);
}

#[test]
fn test_cgroup_v2_unlimited() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = write_temp_file(&dir, "cpu.max", "max 100000\n");
    let v1_q = dir.path().join("missing_quota");
    let v1_p = dir.path().join("missing_period");

    let result = detect_cpu_limit_from_paths(&v2, &v1_q, &v1_p);
    assert!(result.is_none());
}

#[test]
fn test_cgroup_v1_with_limit() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = dir.path().join("missing_v2");
    let v1_q = write_temp_file(&dir, "cpu.cfs_quota_us", "300000\n");
    let v1_p = write_temp_file(&dir, "cpu.cfs_period_us", "100000\n");

    let limit = detect_cpu_limit_from_paths(&v2, &v1_q, &v1_p).unwrap();
    assert_eq!(limit.cores, 3);
    assert_eq!(limit.source, CpuSource::CgroupV1);
}

#[test]
fn test_cgroup_v1_unlimited() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = dir.path().join("missing_v2");
    let v1_q = write_temp_file(&dir, "cpu.cfs_quota_us", "-1\n");
    let v1_p = write_temp_file(&dir, "cpu.cfs_period_us", "100000\n");

    let result = detect_cpu_limit_from_paths(&v2, &v1_q, &v1_p);
    assert!(result.is_none());
}

#[test]
fn test_v2_preferred_over_v1() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = write_temp_file(&dir, "cpu.max", "200000 100000\n");
    let v1_q = write_temp_file(&dir, "cpu.cfs_quota_us", "800000\n");
    let v1_p = write_temp_file(&dir, "cpu.cfs_period_us", "100000\n");

    let limit = detect_cpu_limit_from_paths(&v2, &v1_q, &v1_p).unwrap();
    assert_eq!(limit.cores, 2);
    assert_eq!(limit.source, CpuSource::CgroupV2);
}

#[test]
fn test_v2_unlimited_falls_through_to_v1() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = write_temp_file(&dir, "cpu.max", "max 100000\n");
    let v1_q = write_temp_file(&dir, "cpu.cfs_quota_us", "400000\n");
    let v1_p = write_temp_file(&dir, "cpu.cfs_period_us", "100000\n");

    let limit = detect_cpu_limit_from_paths(&v2, &v1_q, &v1_p).unwrap();
    assert_eq!(limit.cores, 4);
    assert_eq!(limit.source, CpuSource::CgroupV1);
}

#[test]
fn test_no_cgroup_files() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = dir.path().join("missing_v2");
    let v1_q = dir.path().join("missing_quota");
    let v1_p = dir.path().join("missing_period");

    let result = detect_cpu_limit_from_paths(&v2, &v1_q, &v1_p);
    assert!(result.is_none());
}

#[test]
fn test_effective_cpu_cores_nonzero() {
    assert!(effective_cpu_cores() > 0);
}

#[test]
fn cpuset_cores_v2() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = write_temp_file(&dir, "cpuset.cpus.effective", "9-12\n");
    let v1 = dir.path().join("missing");
    assert_eq!(cpuset_cores_from(&v2, &v1), Some(4));
}

#[test]
fn cpuset_cores_v1_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = dir.path().join("missing");
    let v1 = write_temp_file(&dir, "cpuset.cpus", "0,2,4,6\n");
    assert_eq!(cpuset_cores_from(&v2, &v1), Some(4));
}

#[test]
fn cpuset_cores_none_when_no_files() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = dir.path().join("missing_v2");
    let v1 = dir.path().join("missing_v1");
    assert_eq!(cpuset_cores_from(&v2, &v1), None);
}

#[test]
fn cpuset_cores_unaffected_by_thread_affinity() {
    // Pinning the caller to a single CPU must not narrow the answer:
    // the function reports the pod's cpuset, not the thread's.
    let dir = tempfile::tempdir().unwrap();
    let v2 = write_temp_file(&dir, "cpuset.cpus.effective", "9-12\n");
    let v1 = dir.path().join("missing");

    let cores = std::thread::scope(|s| {
        s.spawn(|| {
            #[cfg(target_os = "linux")]
            pin_to_cpu(0);
            cpuset_cores_from(&v2, &v1)
        })
        .join()
        .unwrap()
    });

    assert_eq!(cores, Some(4));
}

#[test]
fn test_display_source() {
    assert_eq!(CpuSource::CgroupV2.to_string(), "cgroup v2");
    assert_eq!(CpuSource::CgroupV1.to_string(), "cgroup v1");
}

// -- parse_cpuset ---------------------------------------------------------

#[test]
fn parse_cpuset_single_values() {
    assert_eq!(parse_cpuset("0,2,4,6"), Some(vec![0, 2, 4, 6]));
}

#[test]
fn parse_cpuset_range() {
    assert_eq!(parse_cpuset("0-3"), Some(vec![0, 1, 2, 3]));
}

#[test]
fn parse_cpuset_mixed() {
    assert_eq!(
        parse_cpuset("0-3,5,7-9"),
        Some(vec![0, 1, 2, 3, 5, 7, 8, 9]),
    );
}

#[test]
fn parse_cpuset_deduplicates_overlaps() {
    assert_eq!(parse_cpuset("0-2,1-3"), Some(vec![0, 1, 2, 3]));
}

#[test]
fn parse_cpuset_single_cpu() {
    assert_eq!(parse_cpuset("5"), Some(vec![5]));
}

#[test]
fn parse_cpuset_rejects_empty() {
    assert_eq!(parse_cpuset(""), None);
}

#[test]
fn parse_cpuset_rejects_invalid() {
    assert_eq!(parse_cpuset("abc"), None);
    assert_eq!(parse_cpuset("1-"), None);
    assert_eq!(parse_cpuset("5-3"), None);
    assert_eq!(parse_cpuset(","), None);
    assert_eq!(parse_cpuset("0-9999"), None); // oversized range
}

#[test]
fn parse_cpuset_range_limits() {
    assert_eq!(parse_cpuset("5-5"), Some(vec![5]));
    let widest: Vec<usize> = (3000..=3000 + 4096).collect();
    assert_eq!(parse_cpuset("3000-7096"), Some(widest));
    assert_eq!(parse_cpuset("3000-7097"), None);
}

// -- available_cpus_from --------------------------------------------------

#[test]
fn cpus_from_intersects_affinity_with_cgroup() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = write_temp_file(&dir, "cpuset.cpus.effective", "0,2,4,6\n");
    let v1 = dir.path().join("missing");

    // affinity sees 0-7 (host), cgroup restricts to 0,2,4,6.
    let result = available_cpus_from(vec![0, 1, 2, 3, 4, 5, 6, 7], &v2, &v1);
    assert_eq!(result, vec![0, 2, 4, 6]);
}

#[test]
fn cpus_from_noncontiguous_cgroup_range() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = write_temp_file(&dir, "cpuset.cpus.effective", "0-3,8-11\n");
    let v1 = dir.path().join("missing");

    let result = available_cpus_from((0..16).collect(), &v2, &v1);
    assert_eq!(result, vec![0, 1, 2, 3, 8, 9, 10, 11]);
}

#[test]
fn cpus_from_affinity_only_when_no_cgroup() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = dir.path().join("missing");
    let v1 = dir.path().join("also_missing");

    let result = available_cpus_from(vec![0, 1, 2, 3], &v2, &v1);
    assert_eq!(result, vec![0, 1, 2, 3]);
}

#[test]
fn cpus_from_cgroup_only_when_affinity_empty() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = write_temp_file(&dir, "cpuset.cpus.effective", "2,4\n");
    let v1 = dir.path().join("missing");

    let result = available_cpus_from(vec![], &v2, &v1);
    assert_eq!(result, vec![2, 4]);
}

#[test]
fn cpus_from_v1_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = dir.path().join("missing");
    let v1 = write_temp_file(&dir, "cpuset.cpus", "1,3,5\n");

    let result = available_cpus_from(vec![0, 1, 2, 3, 4, 5], &v2, &v1);
    assert_eq!(result, vec![1, 3, 5]);
}

#[test]
fn cpus_from_empty_when_nothing_available() {
    let dir = tempfile::tempdir().unwrap();
    let v2 = dir.path().join("missing");
    let v1 = dir.path().join("also_missing");

    let result = available_cpus_from(vec![], &v2, &v1);
    assert!(result.is_empty());
}

#[test]
fn a_zero_quota_or_period_is_no_limit() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing");
    for content in ["0 100000", "200000 0", "", "200000", "x 100000", "200000 x"] {
        let v2 = write_temp_file(&dir, "cpu.max", content);
        assert!(
            detect_cpu_limit_from_paths(&v2, &missing, &missing).is_none(),
            "{content:?}"
        );
    }
    for (quota, period) in [("200000", "0"), ("0", "100000")] {
        let quota = write_temp_file(&dir, "cpu.cfs_quota_us", quota);
        let period = write_temp_file(&dir, "cpu.cfs_period_us", period);
        assert!(detect_cpu_limit_from_paths(&missing, &quota, &period).is_none());
    }
}

#[test]
fn cores_come_from_the_quota_then_the_cpuset_then_parallelism() {
    let quota = Some(CpuLimit {
        cores: 3,
        source: CpuSource::CgroupV2,
    });
    assert_eq!(first_known_cores(quota, || Some(5), || 7), 3);
    assert_eq!(first_known_cores(None, || Some(5), || 7), 5);
    assert_eq!(first_known_cores(None, || None, || 7), 7);
}

#[test]
fn an_unparseable_or_empty_cpuset_is_unknown() {
    let dir = tempfile::tempdir().unwrap();
    for content in ["\n", "0-x\n"] {
        let file = write_temp_file(&dir, "cpuset", content);
        assert_eq!(read_cpuset(&file), None, "{content:?}");
    }
}

/// Runs `test` on its own thread, whose affinity it may change.
#[cfg(target_os = "linux")]
fn on_own_thread<T: Send>(test: impl FnOnce() -> T + Send) -> T {
    std::thread::scope(|scope| scope.spawn(test).join().unwrap())
}

/// The calling thread's allowed CPUs, as the kernel prints them.
#[cfg(target_os = "linux")]
fn allowed_cpus_in_proc() -> Vec<usize> {
    let status = std::fs::read_to_string("/proc/thread-self/status").unwrap();
    let list = status
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
        .unwrap();
    parse_cpuset(list.trim()).unwrap()
}

#[cfg(target_os = "linux")]
#[test]
#[cfg_attr(miri, ignore = "sched_setaffinity on a real thread")]
fn affinity_matches_what_the_kernel_reports() {
    on_own_thread(|| {
        let all = allowed_cpus_in_proc();
        assert_eq!(affinity_cpus(), all);
        // Pinning narrows the affinity, but the cpuset is the whole pod's.
        let cpuset = cpuset_cores();
        let last = *all.last().unwrap();
        assert!(pin_to_cpu(last));
        assert_eq!(allowed_cpus_in_proc(), [last]);
        assert_eq!(available_cpus(), [last]);
        assert_eq!(cpuset_cores(), cpuset);
    });
}

/// The public entry points read this host's own files.
#[cfg(target_os = "linux")]
#[test]
#[cfg_attr(miri, ignore = "reads the host's /proc and /sys")]
fn core_counts_come_from_this_host() {
    let host_cpuset = ["cpuset.cpus.effective", "cpuset/cpuset.cpus"]
        .iter()
        .find_map(|file| read_cpuset(&Path::new("/sys/fs/cgroup").join(file)))
        .map(|cpus| cpus.len());
    assert_eq!(cpuset_cores(), host_cpuset);
    let parallelism = std::thread::available_parallelism().unwrap().get();
    assert_eq!(default_parallelism_cores(), parallelism);
    let expected = detect_cpu_limit()
        .map(|limit| limit.cores)
        .or(host_cpuset)
        .unwrap_or(parallelism);
    assert_eq!(effective_cpu_cores(), expected);
}

/// The calling thread's CPUs. With a single one, a pin that does nothing would
/// look like one that works.
#[cfg(target_os = "linux")]
fn several_cpus() -> Vec<usize> {
    let cpus = affinity_cpus();
    assert!(cpus.len() > 1, "this test needs two CPUs, not {cpus:?}");
    cpus
}

#[cfg(target_os = "linux")]
#[test]
#[cfg_attr(miri, ignore = "sched_setaffinity on a real thread")]
fn pinning_leaves_the_thread_one_cpu() {
    on_own_thread(|| {
        let cpu = *several_cpus().last().unwrap();
        assert!(pin_to_cpu(cpu));
        assert_eq!(affinity_cpus(), [cpu]);
        assert_eq!(default_parallelism_cores(), 1);
    });
}

#[cfg(target_os = "linux")]
#[test]
#[cfg_attr(miri, ignore = "sched_setaffinity on a real thread")]
fn pinning_by_tid_moves_only_that_thread() {
    on_own_thread(|| {
        let before = several_cpus();
        let cpu = *before.last().unwrap();
        let (tid_tx, tid_rx) = std::sync::mpsc::channel();
        let (pinned_tx, pinned_rx) = std::sync::mpsc::channel::<()>();
        let other = std::thread::spawn(move || {
            let tid = rustix::thread::gettid().as_raw_nonzero().get();
            tid_tx.send((tid, affinity_cpus())).unwrap();
            pinned_rx.recv().unwrap();
            affinity_cpus()
        });
        let (tid, others_before) = tid_rx.recv().unwrap();
        assert_eq!(others_before, before);
        // The kernel may leave a live thread out of a listing while others
        // exit, as other tests' threads do under `cargo test`.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !current_process_tids().contains(&tid) {
            assert!(
                std::time::Instant::now() < deadline,
                "{tid} is never listed"
            );
        }
        assert!(pin_tid_to_cpu(tid, cpu));
        pinned_tx.send(()).unwrap();
        assert_eq!(other.join().unwrap(), [cpu]);
        assert_eq!(affinity_cpus(), before, "the caller keeps its own affinity");
    });
}

#[cfg(target_os = "linux")]
#[test]
#[cfg_attr(miri, ignore = "sched_setaffinity on a real thread")]
fn pinning_reports_failure() {
    on_own_thread(|| {
        let before = affinity_cpus();
        let online = read_cpuset(Path::new("/sys/devices/system/cpu/online")).unwrap();
        // None is missing where the machine fills the whole affinity mask.
        if let Some(missing) = (0..1024).find(|cpu| !online.contains(cpu)) {
            assert!(!pin_to_cpu(missing));
        }
        // Tid 0 would mean "the caller".
        assert!(!pin_tid_to_cpu(0, before[0]));
        assert!(!pin_tid_to_cpu(i32::MAX, before[0]));
        assert_eq!(affinity_cpus(), before);
    });
}
