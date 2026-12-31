use super::*;

/// A cgroup root holding `files`, given as (relative path, contents).
fn cgroup_root(files: &[(&str, &str)]) -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    for (path, contents) in files {
        let path = root.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
    }
    root
}

fn headroom(files: &[(&str, &str)]) -> Option<u64> {
    memory_headroom_bytes(cgroup_root(files).path())
}

#[test]
fn headroom_is_the_limit_minus_the_usage() {
    let v2 = [("memory.max", "1000\n"), ("memory.current", "300\n")];
    assert_eq!(headroom(&v2), Some(700));

    let v1 = [
        ("memory/memory.limit_in_bytes", "5000\n"),
        ("memory/memory.usage_in_bytes", "1000\n"),
    ];
    assert_eq!(headroom(&v1), Some(4000));
}

#[test]
fn v2_files_win_over_v1_files() {
    let both = [
        ("memory.max", "1000\n"),
        ("memory.current", "300\n"),
        ("memory/memory.limit_in_bytes", "5000\n"),
        ("memory/memory.usage_in_bytes", "1000\n"),
    ];
    assert_eq!(headroom(&both), Some(700));
}

#[test]
fn usage_above_the_limit_leaves_no_headroom() {
    let files = [("memory.max", "300\n"), ("memory.current", "1000\n")];
    assert_eq!(headroom(&files), Some(0));
}

#[test]
fn headroom_is_unknown_without_a_limit_or_a_usage() {
    assert_eq!(headroom(&[]), None);
    assert_eq!(headroom(&[("memory.max", "1000\n")]), None);
    assert_eq!(headroom(&[("memory.current", "1000\n")]), None);
    // cgroup v2 spells "no limit" as "max".
    let unlimited = [("memory.max", "max\n"), ("memory.current", "1000\n")];
    assert_eq!(headroom(&unlimited), None);
}

#[test]
fn an_implausibly_large_limit_is_no_limit() {
    let with_limit = |limit: u64| {
        headroom(&[
            ("memory.max", &limit.to_string()),
            ("memory.current", "0\n"),
        ])
    };
    assert_eq!(with_limit(1 << 62), Some(1 << 62));
    assert_eq!(with_limit((1 << 62) + 1), None);
}
