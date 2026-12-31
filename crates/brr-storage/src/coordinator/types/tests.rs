use super::*;
use crate::manifest::VersionedFileSet;

fn dummy_fileset() -> VersionedFileSet {
    VersionedFileSet::new("v1".to_string())
}

// ---- ReconciliationPlan ----

#[test]
fn test_plan_new_is_empty() {
    let plan = ReconciliationPlan::new();
    assert!(!plan.has_actions());
    assert_eq!(plan.action_count(), 0);
}

#[test]
fn test_plan_default_is_empty() {
    let plan = ReconciliationPlan::default();
    assert!(!plan.has_actions());
}

#[test]
fn test_plan_push_action() {
    let mut plan = ReconciliationPlan::new();
    plan.push_action(KeyspaceAction::Add {
        keyspace: "ns1".to_string(),
        files: dummy_fileset(),
    });
    assert!(plan.has_actions());
    assert_eq!(plan.action_count(), 1);
}

#[test]
#[should_panic(expected = "plan already contains an action for keyspace 'ns1'")]
fn test_plan_push_action_rejects_duplicate_keyspace() {
    let mut plan = ReconciliationPlan::new();
    plan.push_action(KeyspaceAction::Add {
        keyspace: "ns1".to_string(),
        files: dummy_fileset(),
    });
    plan.push_action(KeyspaceAction::Remove {
        keyspace: "ns1".to_string(),
    });
}

// ---- KeyspaceAction ----

#[test]
fn test_action_keyspace() {
    let add = KeyspaceAction::Add {
        keyspace: "add_ns".to_string(),
        files: dummy_fileset(),
    };
    let update = KeyspaceAction::Update {
        keyspace: "update_ns".to_string(),
        files: dummy_fileset(),
    };
    let remove = KeyspaceAction::Remove {
        keyspace: "remove_ns".to_string(),
    };

    assert_eq!(add.keyspace(), "add_ns");
    assert_eq!(update.keyspace(), "update_ns");
    assert_eq!(remove.keyspace(), "remove_ns");
}

#[test]
fn test_action_type() {
    let add = KeyspaceAction::Add {
        keyspace: "ns".to_string(),
        files: dummy_fileset(),
    };
    let update = KeyspaceAction::Update {
        keyspace: "ns".to_string(),
        files: dummy_fileset(),
    };
    let remove = KeyspaceAction::Remove {
        keyspace: "ns".to_string(),
    };

    assert_eq!(add.action_type(), "add");
    assert_eq!(update.action_type(), "update");
    assert_eq!(remove.action_type(), "remove");
}

#[test]
fn test_action_predicates() {
    let add = KeyspaceAction::Add {
        keyspace: "ns".to_string(),
        files: dummy_fileset(),
    };
    let update = KeyspaceAction::Update {
        keyspace: "ns".to_string(),
        files: dummy_fileset(),
    };
    let remove = KeyspaceAction::Remove {
        keyspace: "ns".to_string(),
    };

    assert!(add.is_add());
    assert!(!add.is_update());
    assert!(!add.is_remove());

    assert!(!update.is_add());
    assert!(update.is_update());
    assert!(!update.is_remove());

    assert!(!remove.is_add());
    assert!(!remove.is_update());
    assert!(remove.is_remove());
}

// ---- ActionResult ----

#[test]
fn test_action_result_success() {
    let r = ActionResult::success("ns1".to_string());
    assert!(r.success);
    assert_eq!(r.keyspace, "ns1");
    assert!(r.error.is_none());
    // Test Debug impl
    let debug = format!("{:?}", r);
    assert!(debug.contains("ns1"));
}

#[test]
fn test_action_result_failure() {
    let r = ActionResult::failure("ns1".to_string(), "download failed".to_string());
    assert!(!r.success);
    assert_eq!(r.error.as_deref(), Some("download failed"));
}

// ---- KeyspaceResult ----

#[test]
fn test_keyspace_result_predicates() {
    let accepted = KeyspaceResult::Accepted(KeyspaceAction::Remove {
        keyspace: "ns".to_string(),
    });
    assert!(accepted.is_accepted());
    assert!(!accepted.is_rejected());
    assert!(!accepted.is_no_change());

    let rejected = KeyspaceResult::Rejected(super::super::error::RejectionReason::InvalidChecksum(
        "bad".to_string(),
    ));
    assert!(!rejected.is_accepted());
    assert!(rejected.is_rejected());
    assert!(!rejected.is_no_change());

    let no_change = KeyspaceResult::NoChange;
    assert!(!no_change.is_accepted());
    assert!(!no_change.is_rejected());
    assert!(no_change.is_no_change());
}

// ---- ReconciliationResult ----

#[test]
fn test_reconciliation_result_accepted() {
    let plan = ReconciliationPlan::new();
    let result = ReconciliationResult::Accepted(plan);
    assert!(result.is_accepted());
    assert!(!result.is_rejected());
    assert!(result.plan().is_some());
    assert!(result.rejection().is_none());
}

#[test]
fn test_reconciliation_result_rejected() {
    let result = ReconciliationResult::Rejected(ManifestRejection::EmptyManifest);
    assert!(!result.is_accepted());
    assert!(result.is_rejected());
    assert!(result.plan().is_none());
    assert!(result.rejection().is_some());
}

// ---- HoldReason ----

#[test]
fn hold_reasons_carry_their_details_and_metric_label() {
    let bulk = HoldReason::PendingBulkRemoval {
        missing: 7,
        allowed: 2,
    };
    let over = HoldReason::OverBudget {
        required_bytes: 900,
        available_bytes: 800,
    };
    let failed = HoldReason::FailedToLoad {
        attempts: 4,
        error: "no such file".to_string(),
    };
    for (reason, metric, text) in [
        (
            HoldReason::PendingRemoval,
            HeldBackReason::PendingRemoval,
            "missing for the removal grace period",
        ),
        (
            bulk,
            HeldBackReason::PendingBulkRemoval,
            "7 manifests went missing at once, more than the 2 removed",
        ),
        (
            HoldReason::Invalid(ManifestRejection::InvalidFormat("bad json".to_string())),
            HeldBackReason::Invalid,
            "invalid format: bad json",
        ),
        (
            over,
            HeldBackReason::OverBudget,
            "footprint of 900 bytes but the storage budget is 800 bytes",
        ),
        (
            failed,
            HeldBackReason::FailedToLoad,
            "4 consecutive attempts to load its target version failed, retrying with backoff: no such file",
        ),
    ] {
        assert_eq!(reason.metric_reason(), metric);
        let shown = reason.to_string();
        assert!(shown.contains(text), "{shown:?} lacks {text:?}");
    }
}

#[test]
fn only_loading_actions_have_a_target_version() {
    let keyspace = || "ks".to_string();
    let files = dummy_fileset();
    let add = KeyspaceAction::Add {
        keyspace: keyspace(),
        files: files.clone(),
    };
    let update = KeyspaceAction::Update {
        keyspace: keyspace(),
        files,
    };
    let remove = KeyspaceAction::Remove {
        keyspace: keyspace(),
    };
    assert_eq!(add.target_version(), Some("v1"));
    assert_eq!(update.target_version(), Some("v1"));
    assert_eq!(remove.target_version(), None);
    assert!(remove.files().is_none());
}
