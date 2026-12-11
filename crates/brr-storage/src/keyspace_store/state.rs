//! Update state machine for keyspace updates.
//!
//! This module defines the state machine that tracks keyspace lifecycle and update phases.

use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

/// Keyspace lifecycle state exposed in INFO command and metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyspaceLifecycleState {
    /// Loading initial data during startup
    Initializing,
    /// Serving traffic normally
    Ready,
    /// Update in progress (still serving from old data)
    Updating,
    /// Update failing but still serving
    Degraded,
    /// Reserved fatal-error state; no production path currently transitions here
    Error,
}

impl fmt::Display for KeyspaceLifecycleState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KeyspaceLifecycleState::Initializing => write!(f, "initializing"),
            KeyspaceLifecycleState::Ready => write!(f, "ready"),
            KeyspaceLifecycleState::Updating => write!(f, "updating"),
            KeyspaceLifecycleState::Degraded => write!(f, "degraded"),
            KeyspaceLifecycleState::Error => write!(f, "error"),
        }
    }
}

/// Update phase for tracking progress through update workflow.
/// Exposed in the INFO command and /status endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdatePhase {
    /// No update in progress
    Idle,
    /// Downloading SST files
    Downloading,
    /// Verifying checksums
    Verifying,
    /// Building serving engine snapshot
    Ingesting,
    /// Progressively publishing a prepared target.
    Activating,
    /// Cleaning up old files
    Cleanup,
}

impl fmt::Display for UpdatePhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            UpdatePhase::Idle => write!(f, "idle"),
            UpdatePhase::Downloading => write!(f, "downloading"),
            UpdatePhase::Verifying => write!(f, "verifying"),
            UpdatePhase::Ingesting => write!(f, "ingesting"),
            UpdatePhase::Activating => write!(f, "activating"),
            UpdatePhase::Cleanup => write!(f, "cleanup"),
        }
    }
}

/// Progress of an opt-in activation, including a halted partial rollout.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ActivationProgress {
    pub source_version: String,
    pub target_version: String,
    pub completed_groups: usize,
    pub total_groups: usize,
    pub elapsed_seconds: f64,
    #[serde(skip)]
    pub(crate) started: std::time::Instant,
}

/// Tracks the state of a single keyspace for observability.
#[derive(Debug, Clone)]
pub struct KeyspaceUpdateState {
    pub activation: Option<ActivationProgress>,
    /// Current lifecycle state
    pub state: KeyspaceLifecycleState,
    /// Current update phase (only relevant when state is Updating)
    pub phase: UpdatePhase,
    /// Last successful update timestamp (seconds since UNIX epoch)
    pub last_update_success: Option<u64>,
    /// Consecutive failure count
    pub consecutive_failures: u32,
    /// Most recent failure reason (truncated to 1024 chars)
    pub last_error: Option<String>,
    /// Unix timestamp of the most recent failure
    pub last_error_ts: Option<u64>,
    /// Version that was being applied when the failure occurred
    pub last_error_version: Option<String>,
}

impl KeyspaceUpdateState {
    /// Create a new state in Initializing state.
    pub fn new_initializing() -> Self {
        Self {
            activation: None,
            state: KeyspaceLifecycleState::Initializing,
            phase: UpdatePhase::Idle,
            last_update_success: None,
            consecutive_failures: 0,
            last_error: None,
            last_error_ts: None,
            last_error_version: None,
        }
    }

    /// Create a new state in Ready state.
    pub fn new_ready() -> Self {
        Self {
            activation: None,
            state: KeyspaceLifecycleState::Ready,
            phase: UpdatePhase::Idle,
            last_update_success: Some(Self::current_timestamp()),
            consecutive_failures: 0,
            last_error: None,
            last_error_ts: None,
            last_error_version: None,
        }
    }

    /// Begin an update (transition to Updating state, Downloading phase).
    pub fn begin_update(&mut self) {
        self.activation = None;
        self.state = KeyspaceLifecycleState::Updating;
        self.phase = UpdatePhase::Downloading;
    }

    /// Advance to next phase in update workflow.
    pub fn advance_phase(&mut self, phase: UpdatePhase) {
        self.phase = phase;
    }

    /// Complete update successfully (transition to Ready state).
    pub fn complete_update(&mut self) {
        self.activation = None;
        self.state = KeyspaceLifecycleState::Ready;
        self.phase = UpdatePhase::Idle;
        self.last_update_success = Some(Self::current_timestamp());
        self.consecutive_failures = 0;
        self.last_error = None;
        self.last_error_ts = None;
        self.last_error_version = None;
    }

    /// Fail update (increment failure counter, transition to Degraded after threshold).
    ///
    /// Stores the error context (reason, timestamp, target version) for diagnostics.
    pub fn fail_update(
        &mut self,
        degraded_threshold: u32,
        reason: &str,
        target_version: Option<&str>,
    ) {
        self.consecutive_failures += 1;
        if self.consecutive_failures >= degraded_threshold {
            self.state = KeyspaceLifecycleState::Degraded;
        } else {
            // Return to Ready state if still below threshold
            self.state = KeyspaceLifecycleState::Ready;
        }
        self.phase = UpdatePhase::Idle;
        self.last_error = Some(Self::truncate_reason(reason));
        self.last_error_ts = Some(Self::current_timestamp());
        self.last_error_version = target_version.map(ToString::to_string);
    }

    /// Mark as fatal error (transition to Error state).
    ///
    /// Reserved for future use — no production code path currently calls this.
    /// Retained as a defensive mechanism for potential infrastructure-level checks.
    pub fn set_error(&mut self, reason: Option<&str>) {
        self.state = KeyspaceLifecycleState::Error;
        self.phase = UpdatePhase::Idle;
        if let Some(r) = reason {
            self.last_error = Some(Self::truncate_reason(r));
            self.last_error_ts = Some(Self::current_timestamp());
        }
    }

    /// Recover from Degraded state (called after successful update).
    pub fn recover(&mut self) {
        self.state = KeyspaceLifecycleState::Ready;
        self.consecutive_failures = 0;
        self.last_error = None;
        self.last_error_ts = None;
        self.last_error_version = None;
    }

    /// Truncate a reason string to at most 1024 characters, respecting UTF-8 char boundaries.
    fn truncate_reason(reason: &str) -> String {
        const MAX_LEN: usize = 1024;
        if reason.len() <= MAX_LEN {
            return reason.to_string();
        }
        // Find a char boundary at or before MAX_LEN
        let mut end = MAX_LEN;
        while !reason.is_char_boundary(end) {
            end -= 1;
        }
        let mut truncated = reason[..end].to_string();
        truncated.push_str("...");
        truncated
    }

    /// Calculate update lag in seconds (None if never updated).
    pub fn update_lag_seconds(&self) -> Option<u64> {
        self.last_update_success.map(|last| {
            let now = Self::current_timestamp();
            now.saturating_sub(last)
        })
    }

    fn current_timestamp() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    }
}

#[cfg(test)]
mod tests;
