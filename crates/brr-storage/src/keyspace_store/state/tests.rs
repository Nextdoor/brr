use super::*;

#[test]
fn test_keyspace_state_display() {
    assert_eq!(
        KeyspaceLifecycleState::Initializing.to_string(),
        "initializing"
    );
    assert_eq!(KeyspaceLifecycleState::Ready.to_string(), "ready");
    assert_eq!(KeyspaceLifecycleState::Updating.to_string(), "updating");
    assert_eq!(KeyspaceLifecycleState::Degraded.to_string(), "degraded");
    assert_eq!(KeyspaceLifecycleState::Error.to_string(), "error");
}

#[test]
fn test_update_phase_display() {
    assert_eq!(UpdatePhase::Idle.to_string(), "idle");
    assert_eq!(UpdatePhase::Downloading.to_string(), "downloading");
    assert_eq!(UpdatePhase::Verifying.to_string(), "verifying");
    assert_eq!(UpdatePhase::Ingesting.to_string(), "ingesting");
    assert_eq!(UpdatePhase::Activating.to_string(), "activating");
    assert_eq!(UpdatePhase::Cleanup.to_string(), "cleanup");
}

#[test]
fn test_state_lifecycle() {
    let mut state = KeyspaceUpdateState::new_initializing();
    assert_eq!(state.state, KeyspaceLifecycleState::Initializing);
    assert_eq!(state.phase, UpdatePhase::Idle);

    // Begin update from Initializing - transitions to Updating
    state.begin_update();
    assert_eq!(state.state, KeyspaceLifecycleState::Updating);
    assert_eq!(state.phase, UpdatePhase::Downloading);

    // Advance through phases
    state.advance_phase(UpdatePhase::Verifying);
    assert_eq!(state.phase, UpdatePhase::Verifying);

    state.advance_phase(UpdatePhase::Ingesting);
    assert_eq!(state.phase, UpdatePhase::Ingesting);

    state.advance_phase(UpdatePhase::Cleanup);
    assert_eq!(state.phase, UpdatePhase::Cleanup);

    // Complete successfully
    state.complete_update();
    assert_eq!(state.state, KeyspaceLifecycleState::Ready);
    assert_eq!(state.phase, UpdatePhase::Idle);
    assert_eq!(state.consecutive_failures, 0);
    assert!(state.last_update_success.is_some());
}

#[test]
fn test_failure_handling() {
    let mut state = KeyspaceUpdateState::new_ready();
    state.begin_update();

    // First failure - return to ready
    state.fail_update(3, "test error", None);
    assert_eq!(state.state, KeyspaceLifecycleState::Ready);
    assert_eq!(state.consecutive_failures, 1);

    // Second failure - still ready
    state.begin_update();
    state.fail_update(3, "test error", None);
    assert_eq!(state.state, KeyspaceLifecycleState::Ready);
    assert_eq!(state.consecutive_failures, 2);

    // Third failure - degraded
    state.begin_update();
    state.fail_update(3, "test error", None);
    assert_eq!(state.state, KeyspaceLifecycleState::Degraded);
    assert_eq!(state.consecutive_failures, 3);

    // Successful update recovers
    state.begin_update();
    state.complete_update();
    assert_eq!(state.state, KeyspaceLifecycleState::Ready);
    assert_eq!(state.consecutive_failures, 0);
}

#[test]
fn test_error_state() {
    let mut state = KeyspaceUpdateState::new_ready();
    state.set_error(None);
    assert_eq!(state.state, KeyspaceLifecycleState::Error);
    assert_eq!(state.phase, UpdatePhase::Idle);
}

#[test]
fn test_error_context_stored_on_failure() {
    let mut state = KeyspaceUpdateState::new_ready();
    state.begin_update();
    state.fail_update(3, "checksum mismatch", Some("v42"));

    assert_eq!(state.last_error.as_deref(), Some("checksum mismatch"));
    assert!(state.last_error_ts.is_some());
    assert_eq!(state.last_error_version.as_deref(), Some("v42"));
}

#[test]
fn test_error_context_cleared_on_success() {
    let mut state = KeyspaceUpdateState::new_ready();
    state.begin_update();
    state.fail_update(3, "download failed", Some("v1"));

    // Verify error context is set
    assert!(state.last_error.is_some());

    // Successful update clears error context
    state.begin_update();
    state.complete_update();
    assert!(state.last_error.is_none());
    assert!(state.last_error_ts.is_none());
    assert!(state.last_error_version.is_none());
}

#[test]
fn test_error_context_preserved_across_failures() {
    let mut state = KeyspaceUpdateState::new_ready();

    state.begin_update();
    state.fail_update(3, "first error", Some("v1"));
    assert_eq!(state.last_error.as_deref(), Some("first error"));
    assert_eq!(state.last_error_version.as_deref(), Some("v1"));

    // Second failure overwrites error context
    state.begin_update();
    state.fail_update(3, "second error", Some("v2"));
    assert_eq!(state.last_error.as_deref(), Some("second error"));
    assert_eq!(state.last_error_version.as_deref(), Some("v2"));
}

#[test]
fn test_truncate_reason() {
    // Short strings pass through unchanged
    let short = "short error";
    assert_eq!(KeyspaceUpdateState::truncate_reason(short), "short error");

    // Exactly 1024 chars passes through unchanged
    let exact = "a".repeat(1024);
    assert_eq!(KeyspaceUpdateState::truncate_reason(&exact), exact);

    // Longer strings are truncated with "..."
    let long = "a".repeat(2000);
    let truncated = KeyspaceUpdateState::truncate_reason(&long);
    assert!(truncated.ends_with("..."));
    assert!(truncated.len() <= 1027); // 1024 + "..."
}

#[test]
fn test_truncate_reason_utf8_boundary() {
    // Byte 1024 falls inside the first two-byte character.
    let ascii = "a".repeat(1023);
    let reason = format!("{ascii}{}", "\u{e9}".repeat(10));
    assert_eq!(
        KeyspaceUpdateState::truncate_reason(&reason),
        format!("{ascii}...")
    );
}

#[test]
fn test_fail_update_without_version() {
    let mut state = KeyspaceUpdateState::new_ready();
    state.begin_update();
    state.fail_update(3, "error without version", None);

    assert_eq!(state.last_error.as_deref(), Some("error without version"));
    assert!(state.last_error_version.is_none());
}

#[test]
fn test_set_error_with_reason() {
    let mut state = KeyspaceUpdateState::new_ready();
    state.set_error(Some("fatal RocksDB corruption"));
    assert_eq!(state.state, KeyspaceLifecycleState::Error);
    assert_eq!(
        state.last_error.as_deref(),
        Some("fatal RocksDB corruption")
    );
    assert!(state.last_error_ts.is_some());
}

#[test]
fn test_set_error_without_reason() {
    let mut state = KeyspaceUpdateState::new_ready();
    state.set_error(None);
    assert_eq!(state.state, KeyspaceLifecycleState::Error);
    assert!(state.last_error.is_none());
}

#[test]
fn test_updates_are_stamped_with_the_unix_time() {
    let now = || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    };
    let mut state = KeyspaceUpdateState::new_ready();
    let before = now();
    state.begin_update();
    state.complete_update();
    let stamp = state.last_update_success.unwrap();
    assert!((before..=now()).contains(&stamp), "{stamp}");
}

#[test]
fn test_update_lag() {
    let state = KeyspaceUpdateState::new_initializing();
    assert!(state.update_lag_seconds().is_none());

    let state = KeyspaceUpdateState::new_ready();
    let lag = state.update_lag_seconds().unwrap();
    assert!(lag < 2); // Should be very recent
}
