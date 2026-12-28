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
