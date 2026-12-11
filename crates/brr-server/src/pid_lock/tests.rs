use super::*;

#[test]
fn acquires_lock_and_writes_pid() {
    let dir = tempfile::tempdir().unwrap();
    let lock = PidLockFile::acquire(dir.path(), Duration::from_secs(1)).unwrap();

    let contents = std::fs::read_to_string(dir.path().join("brr.pid")).unwrap();
    assert_eq!(contents.trim(), std::process::id().to_string());

    drop(lock);
}

#[test]
fn reacquires_after_drop() {
    let dir = tempfile::tempdir().unwrap();

    let lock1 = PidLockFile::acquire(dir.path(), Duration::from_secs(1)).unwrap();
    drop(lock1);

    // Second acquire should succeed immediately.
    let lock2 = PidLockFile::acquire(dir.path(), Duration::from_secs(1)).unwrap();
    drop(lock2);
}

#[test]
fn times_out_when_held_by_another_fd() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("brr.pid");

    // Simulate another holder by locking from a separate fd.
    let holder = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .unwrap();
    rustix::fs::flock(
        &holder,
        rustix::fs::FlockOperation::NonBlockingLockExclusive,
    )
    .unwrap();
    writeln!(&holder, "99999").unwrap();

    // Try to acquire with a short timeout — should fail.
    let timeout = Duration::from_secs(2);
    let start = Instant::now();
    let result = PidLockFile::acquire(dir.path(), timeout);

    assert!(result.is_err());
    assert!(start.elapsed() >= timeout);

    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("99999"),
        "error should mention holder PID: {err}"
    );

    drop(holder);
}

#[test]
fn succeeds_when_holder_releases_during_wait() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("brr.pid");

    // Hold the lock from a separate fd.
    let holder = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .unwrap();
    rustix::fs::flock(
        &holder,
        rustix::fs::FlockOperation::NonBlockingLockExclusive,
    )
    .unwrap();

    // Release the lock after a short delay.
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(500));
        drop(holder);
    });

    // Should acquire within timeout.
    let lock = PidLockFile::acquire(dir.path(), Duration::from_secs(5)).unwrap();
    drop(lock);
}

#[test]
fn creates_data_dir_if_missing() {
    let dir = tempfile::tempdir().unwrap();
    let nested = dir.path().join("nested").join("data");

    let lock = PidLockFile::acquire(&nested, Duration::from_secs(1)).unwrap();
    assert!(nested.join("brr.pid").exists());

    drop(lock);
}

#[test]
fn file_survives_drop() {
    let dir = tempfile::tempdir().unwrap();

    let lock = PidLockFile::acquire(dir.path(), Duration::from_secs(1)).unwrap();
    drop(lock);

    // The lock file must still exist after drop (never deleted).
    assert!(dir.path().join("brr.pid").exists());
}

#[test]
fn overwrites_stale_pid_from_previous_holder() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("brr.pid");

    // Write a fake stale PID.
    std::fs::write(&path, "12345\n").unwrap();

    // Acquire should succeed (no flock held) and overwrite the PID.
    let lock = PidLockFile::acquire(dir.path(), Duration::from_secs(1)).unwrap();
    let contents = std::fs::read_to_string(&path).unwrap();
    assert_eq!(contents.trim(), std::process::id().to_string());

    drop(lock);
}
