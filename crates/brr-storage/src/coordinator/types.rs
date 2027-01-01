//! Core types for reconciliation plans and actions.

use brr_metrics::storage::HeldBackReason;

use crate::manifest::VersionedFileSet;

use super::error::ManifestRejection;

/// A plan of actions to execute based on reconciliation.
#[derive(Debug, Clone)]
pub struct ReconciliationPlan {
    /// Actions to execute.
    pub actions: Vec<KeyspaceAction>,
    pub held: Vec<HeldKeyspace>,
    /// Checksum of the manifest that was reconciled.
    #[allow(dead_code)]
    pub manifest_checksum: Option<String>,
}

impl ReconciliationPlan {
    /// Create a new empty plan.
    pub fn new() -> Self {
        Self {
            actions: Vec::new(),
            held: Vec::new(),
            manifest_checksum: None,
        }
    }

    /// Check if the plan has any actions to execute.
    pub fn has_actions(&self) -> bool {
        !self.actions.is_empty()
    }

    /// Get the number of actions in the plan.
    pub fn action_count(&self) -> usize {
        self.actions.len()
    }

    /// Add an action to the plan.
    ///
    /// Debug builds assert that a plan never contains two actions for the
    /// same keyspace. Concurrent execution of a plan relies on every action
    /// targeting a distinct keyspace; this invariant is what makes that safe.
    pub fn push_action(&mut self, action: KeyspaceAction) {
        debug_assert!(
            !self
                .actions
                .iter()
                .any(|a| a.keyspace() == action.keyspace()),
            "plan already contains an action for keyspace '{}'",
            action.keyspace(),
        );
        self.actions.push(action);
    }
}

impl Default for ReconciliationPlan {
    fn default() -> Self {
        Self::new()
    }
}

/// An action to perform on a keyspace.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub enum KeyspaceAction {
    /// Download and ingest a new keyspace.
    Add {
        keyspace: String,
        files: VersionedFileSet,
    },
    /// Download and swap an existing keyspace.
    Update {
        keyspace: String,
        files: VersionedFileSet,
    },
    /// Removal of a keyspace whose manifest is gone.
    Remove { keyspace: String },
}

impl KeyspaceAction {
    /// Get the keyspace name for this action.
    #[allow(dead_code)]
    pub fn keyspace(&self) -> &str {
        match self {
            Self::Add { keyspace, .. } => keyspace,
            Self::Update { keyspace, .. } => keyspace,
            Self::Remove { keyspace } => keyspace,
        }
    }

    /// The files this action loads; `None` for a removal.
    pub fn files(&self) -> Option<&VersionedFileSet> {
        match self {
            Self::Add { files, .. } | Self::Update { files, .. } => Some(files),
            Self::Remove { .. } => None,
        }
    }

    /// The version this action loads; `None` for a removal.
    pub fn target_version(&self) -> Option<&str> {
        self.files().map(|files| files.version.as_str())
    }

    /// Get the action type as a string (for metrics).
    pub fn action_type(&self) -> &'static str {
        match self {
            Self::Add { .. } => "add",
            Self::Update { .. } => "update",
            Self::Remove { .. } => "remove",
        }
    }

    /// Check if this is an add action.
    #[allow(dead_code)]
    pub fn is_add(&self) -> bool {
        matches!(self, Self::Add { .. })
    }

    /// Check if this is an update action.
    #[allow(dead_code)]
    pub fn is_update(&self) -> bool {
        matches!(self, Self::Update { .. })
    }

    /// Check if this is a remove action.
    #[allow(dead_code)]
    pub fn is_remove(&self) -> bool {
        matches!(self, Self::Remove { .. })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct HeldKeyspace {
    pub keyspace: String,
    pub reason: HoldReason,
}

#[derive(Debug, Clone, PartialEq)]
pub enum HoldReason {
    PendingRemoval,
    PendingBulkRemoval {
        missing: usize,
        allowed: usize,
    },
    Invalid(ManifestRejection),
    OverBudget {
        required_bytes: u64,
        available_bytes: u64,
    },
    FailedToLoad {
        attempts: u32,
        error: String,
    },
}

impl HoldReason {
    pub fn metric_reason(&self) -> HeldBackReason {
        match self {
            Self::PendingRemoval => HeldBackReason::PendingRemoval,
            Self::PendingBulkRemoval { .. } => HeldBackReason::PendingBulkRemoval,
            Self::Invalid(_) => HeldBackReason::Invalid,
            Self::OverBudget { .. } => HeldBackReason::OverBudget,
            Self::FailedToLoad { .. } => HeldBackReason::FailedToLoad,
        }
    }
}

impl std::fmt::Display for HoldReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PendingRemoval => write!(
                f,
                "manifest is gone; the keyspace is removed once it has been missing for the removal grace period"
            ),
            Self::PendingBulkRemoval { missing, allowed } => write!(
                f,
                "{missing} manifests went missing at once, more than the {allowed} removed on the normal grace; the keyspace is removed once its manifest has been missing for the bulk removal grace period"
            ),
            Self::Invalid(rejection) => write!(f, "{rejection}"),
            Self::OverBudget {
                required_bytes,
                available_bytes,
            } => write!(
                f,
                "change needs a peak footprint of {required_bytes} bytes but the storage budget is {available_bytes} bytes"
            ),
            Self::FailedToLoad { attempts, error } => write!(
                f,
                "{attempts} consecutive attempts to load its target version failed, retrying with backoff: {error}"
            ),
        }
    }
}

/// Result of executing a single action.
pub struct ActionResult {
    /// The keyspace this action affected.
    pub keyspace: String,
    /// Whether the action succeeded.
    pub success: bool,
    /// Error message if failed.
    pub error: Option<String>,
}

impl ActionResult {
    /// Create a successful action result.
    pub fn success(keyspace: String) -> Self {
        Self {
            keyspace,
            success: true,
            error: None,
        }
    }

    /// Create a failed action result.
    pub fn failure(keyspace: String, error: String) -> Self {
        Self {
            keyspace,
            success: false,
            error: Some(error),
        }
    }
}

impl std::fmt::Debug for ActionResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActionResult")
            .field("keyspace", &self.keyspace)
            .field("success", &self.success)
            .field("error", &self.error)
            .finish()
    }
}

/// Result of reconciling a single keyspace (per-keyspace reconciler).
#[derive(Debug)]
#[allow(dead_code)]
pub enum KeyspaceResult {
    /// Keyspace was accepted and action was executed.
    Accepted(KeyspaceAction),
    /// Keyspace was rejected with a reason.
    Rejected(super::error::RejectionReason),
    /// No change needed for this keyspace.
    NoChange,
}

impl KeyspaceResult {
    /// Check if the keyspace was accepted.
    #[allow(dead_code)]
    pub fn is_accepted(&self) -> bool {
        matches!(self, Self::Accepted(_))
    }

    /// Check if the keyspace was rejected.
    #[allow(dead_code)]
    pub fn is_rejected(&self) -> bool {
        matches!(self, Self::Rejected(_))
    }

    /// Check if no change was needed.
    #[allow(dead_code)]
    pub fn is_no_change(&self) -> bool {
        matches!(self, Self::NoChange)
    }
}

/// Result of a batch reconciliation attempt.
#[derive(Debug)]
pub enum ReconciliationResult {
    /// Manifest was accepted and a plan was generated.
    Accepted(ReconciliationPlan),
    /// Manifest was rejected for safety reasons.
    Rejected(ManifestRejection),
}

impl ReconciliationResult {
    /// Check if the manifest was accepted.
    #[allow(dead_code)]
    pub fn is_accepted(&self) -> bool {
        matches!(self, Self::Accepted(_))
    }

    /// Check if the manifest was rejected.
    #[allow(dead_code)]
    pub fn is_rejected(&self) -> bool {
        matches!(self, Self::Rejected(_))
    }

    /// Get the plan if accepted.
    #[allow(dead_code)]
    pub fn plan(&self) -> Option<&ReconciliationPlan> {
        match self {
            Self::Accepted(plan) => Some(plan),
            Self::Rejected(_) => None,
        }
    }

    /// Get the rejection reason if rejected.
    #[allow(dead_code)]
    pub fn rejection(&self) -> Option<&ManifestRejection> {
        match self {
            Self::Accepted(_) => None,
            Self::Rejected(reason) => Some(reason),
        }
    }
}

#[cfg(test)]
mod tests;
