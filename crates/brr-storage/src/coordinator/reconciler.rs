//! Manifest reconciliation - the safety layer between remote manifests and local storage.
//!
//! The Reconciler validates incoming manifests, compares them against local state,
//! and decides which changes apply. A problem with one keyspace holds back only
//! that keyspace; only an empty manifest set is rejected outright.
//!
//! Keyspace removal is driven by manifest absence: a keyspace is removed once
//! its manifest has been missing for the removal grace period, whether or not
//! it is still being read. Every pod sees the same listing, so they drop it at
//! about the same time, and a single bad poll cannot remove data. When more
//! manifests are missing at once than the bulk-removal limit allows, they wait
//! the much longer bulk grace instead, so a mistake that deletes many manifests
//! leaves time to notice before every pod drops them.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, error};

use super::error::ManifestRejection;
use super::manifest_source::InvalidManifest;
use super::types::{
    HeldKeyspace, HoldReason, KeyspaceAction, ReconciliationPlan, ReconciliationResult,
};
use crate::keyspace_store::KeyspaceStore;
use crate::manifest::{
    KeyspaceManifest, Sha256Digest, SlotGroupSpec, VersionedFileSet, VersionedSlotGroup,
};

// ============================================================================
// Configuration
// ============================================================================

/// Configuration for the Reconciler.
#[derive(Debug, Clone)]
pub struct ReconcilerConfig {
    /// Allowed URL schemes for file paths.
    pub allowed_schemes: Vec<String>,

    /// Number of consecutive rejections before alerting.
    pub alert_after_rejections: usize,

    /// How long a keyspace's manifest must stay missing before the keyspace is removed.
    ///
    /// Default: 5 minutes.
    pub removal_grace: Duration,

    /// Most missing keyspaces removed on `removal_grace`; more at once wait `removal_bulk_grace`.
    pub removal_bulk_max_keyspaces: usize,

    /// The same limit as a percentage of the keyspaces the pod serves, rounded down; the smaller applies.
    pub removal_bulk_max_percent: u32,

    /// How long missing keyspaces wait when more are missing at once than the bulk limit allows.
    pub removal_bulk_grace: Duration,

    /// Most keyspaces a cold pod may become ready without.
    pub startup_max_missing_keyspaces: usize,

    /// Most keyspaces a cold pod may become ready without, as a percentage of the manifest set, rounded down.
    pub startup_max_missing_percent: u32,

    /// How long a keyspace must keep failing to load before a cold pod becomes ready without it.
    pub startup_failed_load_wait: Duration,

    /// Emergency override: a cold pod becomes ready without every keyspace it cannot load, however many.
    pub startup_ignore_missing_limit: bool,

    /// Expected total slot-group count for manifests.
    ///
    /// When set, every manifest must have exactly this many slot-group
    /// entries. This protects against loading data produced for a
    /// different cluster topology.
    pub expected_slot_group_count: Option<usize>,

    /// Total number of shards in the cluster.
    ///
    /// Used with `local_shard_id` to derive which slot groups this node owns.
    pub shard_count: Option<usize>,

    /// Local shard ID for manifest filtering.
    ///
    /// When set, only SST files belonging to this shard's owned slot groups
    /// are loaded from the manifest. This is required for the SST engine,
    /// which requires non-overlapping key ranges within a layer.
    ///
    /// When `None` (single-shard deployments), all shard files are loaded.
    pub local_shard_id: Option<u32>,
}

impl Default for ReconcilerConfig {
    fn default() -> Self {
        Self {
            allowed_schemes: vec!["file://".to_string(), "s3://".to_string()],
            alert_after_rejections: 3,
            removal_grace: Duration::from_secs(5 * 60),
            removal_bulk_max_keyspaces: 3,
            removal_bulk_max_percent: 5,
            removal_bulk_grace: Duration::from_secs(24 * 60 * 60),
            startup_max_missing_keyspaces: 3,
            startup_max_missing_percent: 5,
            startup_failed_load_wait: Duration::from_secs(120),
            startup_ignore_missing_limit: false,
            expected_slot_group_count: None,
            shard_count: None,
            local_shard_id: None,
        }
    }
}

/// A keyspace change waiting out a retry backoff after it failed to load.
#[derive(Debug, Clone)]
pub(crate) struct DeferredLoad {
    /// The target version that failed; a different version is not deferred.
    pub version: String,
    pub hold: HoldReason,
}

// ============================================================================
// Reconciler Implementation
// ============================================================================

/// The Reconciler - validates manifests and computes reconciliation plans.
pub struct Reconciler {
    config: ReconcilerConfig,
    consecutive_rejections: usize,
    deferred_loads: HashMap<String, DeferredLoad>,
    missing: HashMap<String, Missing>,
    last_listed: Arc<HashMap<String, Instant>>,
}

/// A keyspace whose manifest is missing, from the first cycle that found it missing.
struct Missing {
    since: Instant,
    /// Set once the keyspace went missing along with more than the bulk-removal
    /// limit allows. It keeps the bulk grace until its manifest returns or it is
    /// removed, so removing other keyspaces of the same bulk disappearance does
    /// not shorten its wait.
    bulk: Option<HoldReason>,
}

impl Reconciler {
    /// Create a new Reconciler with default configuration.
    pub fn new() -> Self {
        Self::with_config(ReconcilerConfig::default())
    }

    /// Create a new Reconciler with the given configuration.
    pub fn with_config(config: ReconcilerConfig) -> Self {
        Self {
            config,
            consecutive_rejections: 0,
            deferred_loads: HashMap::new(),
            missing: HashMap::new(),
            last_listed: Arc::new(HashMap::new()),
        }
    }

    /// Hold back these keyspaces' changes to the given versions on the following
    /// reconciliations, before storage-budget admission, so a change waiting out
    /// a retry backoff reserves no budget. Replaces the previous set.
    pub(crate) fn defer_loads(&mut self, deferred: HashMap<String, DeferredLoad>) {
        self.deferred_loads = deferred;
    }

    /// When each keyspace was last present in any listing, including listings
    /// this reconciler never planned. A missing keyspace listed after it went
    /// missing came back in between, so its removal grace restarts.
    pub(crate) fn note_last_listed(&mut self, last_listed: Arc<HashMap<String, Instant>>) {
        self.last_listed = last_listed;
    }

    /// Get the current consecutive rejection count.
    pub fn consecutive_rejections(&self) -> usize {
        self.consecutive_rejections
    }

    /// Check if we should alert based on consecutive rejections.
    pub fn should_alert(&self) -> bool {
        self.consecutive_rejections >= self.config.alert_after_rejections
    }

    /// Reconcile manifests against local stores.
    ///
    /// This is the main entry point for reconciliation:
    /// 1. Reject an empty manifest set
    /// 2. Hold back invalid or unparseable manifests and duplicated keyspace names
    /// 3. Compare valid manifests against local stores to find adds and updates
    /// 4. Hold back changes that do not fit the storage capacity budget (dedup-aware)
    /// 5. Remove keyspaces whose manifest has been gone for the removal grace period
    ///
    /// Legacy `remove: true` manifests never reach this layer — manifest
    /// sources drop them at the fetch boundary.
    ///
    /// # Arguments
    /// * `manifests` - The keyspace manifests to reconcile
    /// * `invalid` - Listed manifests that could not be parsed
    /// * `stores` - Current stores map (used to check recent query times)
    /// * `storage_capacity` - Configured storage budget in bytes for
    ///   `data_dir`. Pass `None` to skip the capacity check (no budget
    ///   configured).
    /// * `listed_at` - When the listing that produced `manifests` was taken.
    ///   Removal grace is measured against it, not the clock.
    pub(crate) fn reconcile_at(
        &mut self,
        manifests: &[KeyspaceManifest],
        invalid: &[InvalidManifest],
        stores: &HashMap<String, Arc<KeyspaceStore>>,
        storage_capacity: Option<u64>,
        listed_at: Instant,
    ) -> ReconciliationResult {
        if manifests.is_empty() && invalid.is_empty() {
            self.consecutive_rejections += 1;
            return ReconciliationResult::Rejected(ManifestRejection::EmptyManifest);
        }
        self.consecutive_rejections = 0;

        let mut plan = ReconciliationPlan::new();
        let valid = self.valid_manifests(manifests, invalid, &mut plan.held);
        let mut changes = self.changes(&valid, stores);
        changes.retain(|action| {
            let Some(deferred) = self.deferred_loads.get(action.keyspace()) else {
                return true;
            };
            let target = match action {
                KeyspaceAction::Add { files, .. } | KeyspaceAction::Update { files, .. } => {
                    &files.version
                }
                KeyspaceAction::Remove { .. } => return true,
            };
            if *target != deferred.version {
                return true;
            }
            plan.held.push(HeldKeyspace {
                keyspace: action.keyspace().to_string(),
                reason: deferred.hold.clone(),
            });
            false
        });
        if let Some(capacity) = storage_capacity {
            changes = Self::admit_within_budget(changes, stores, capacity, &mut plan.held);
        }
        for action in changes {
            plan.push_action(action);
        }

        let named: HashSet<&str> = manifests
            .iter()
            .map(|m| m.keyspace.as_str())
            .chain(invalid.iter().map(|m| m.keyspace.as_str()))
            .collect();
        for keyspace in self.removals(stores, &named, listed_at, &mut plan.held) {
            plan.push_action(KeyspaceAction::Remove { keyspace });
        }

        ReconciliationResult::Accepted(plan)
    }

    /// Reconcile a listing taken now.
    #[cfg(test)]
    pub(crate) fn reconcile(
        &mut self,
        manifests: &[KeyspaceManifest],
        invalid: &[InvalidManifest],
        stores: &HashMap<String, Arc<KeyspaceStore>>,
        storage_capacity: Option<u64>,
    ) -> ReconciliationResult {
        self.reconcile_at(manifests, invalid, stores, storage_capacity, Instant::now())
    }

    fn valid_manifests<'a>(
        &self,
        manifests: &'a [KeyspaceManifest],
        invalid: &[InvalidManifest],
        held: &mut Vec<HeldKeyspace>,
    ) -> Vec<&'a KeyspaceManifest> {
        let mut occurrences: HashMap<&str, usize> = HashMap::new();
        for keyspace in manifests
            .iter()
            .map(|m| m.keyspace.as_str())
            .chain(invalid.iter().map(|m| m.keyspace.as_str()))
        {
            *occurrences.entry(keyspace).or_default() += 1;
        }

        let mut duplicates_held: HashSet<&str> = HashSet::new();
        let mut valid = Vec::with_capacity(manifests.len());
        let parsed = manifests.iter().map(|m| (m.keyspace.as_str(), Ok(m)));
        let unparsed = invalid
            .iter()
            .map(|m| (m.keyspace.as_str(), Err(m.reason.as_str())));
        for (keyspace, entry) in parsed.chain(unparsed) {
            let rejection = if occurrences[keyspace] > 1 {
                if !duplicates_held.insert(keyspace) {
                    continue;
                }
                ManifestRejection::DuplicateKeyspaceName {
                    keyspace: keyspace.to_string(),
                }
            } else {
                match entry {
                    Ok(manifest) => match self.validate_manifest(manifest) {
                        Ok(()) => {
                            valid.push(manifest);
                            continue;
                        }
                        Err(rejection) => rejection,
                    },
                    Err(reason) => ManifestRejection::InvalidFormat(reason.to_string()),
                }
            };
            held.push(HeldKeyspace {
                keyspace: keyspace.to_string(),
                reason: HoldReason::Invalid(rejection),
            });
        }
        valid
    }

    fn validate_manifest(&self, manifest: &KeyspaceManifest) -> Result<(), ManifestRejection> {
        if manifest.keyspace.is_empty() {
            return Err(ManifestRejection::InvalidFormat(
                "keyspace name cannot be empty".to_string(),
            ));
        }

        if let Some(expected_slot_groups) = self.config.expected_slot_group_count {
            let actual_slot_groups = manifest.num_slot_groups as usize;
            if actual_slot_groups != expected_slot_groups {
                return Err(ManifestRejection::SlotGroupCountMismatch {
                    keyspace: manifest.keyspace.clone(),
                    expected_slot_groups,
                    actual_slot_groups,
                });
            }
        }

        for file in manifest.all_files() {
            if !self.is_valid_file_scheme(file.scheme()) {
                return Err(ManifestRejection::InvalidFileReference {
                    path: file.url().to_string(),
                    reason: format!(
                        "scheme '{}' not allowed (must be one of: {})",
                        file.scheme(),
                        self.config.allowed_schemes.join(", ")
                    ),
                });
            }
        }

        Ok(())
    }

    /// Check if a file scheme is allowed.
    fn is_valid_file_scheme(&self, scheme: &str) -> bool {
        self.config.allowed_schemes.iter().any(|allowed| {
            // allowed_schemes may contain "file://" or just "file"
            // Normalize to just the scheme name for comparison
            let allowed_scheme = allowed.trim_end_matches("://");
            allowed_scheme.eq_ignore_ascii_case(scheme)
        })
    }

    fn changes(
        &self,
        manifests: &[&KeyspaceManifest],
        stores: &HashMap<String, Arc<KeyspaceStore>>,
    ) -> Vec<KeyspaceAction> {
        let mut updates = Vec::new();
        let mut adds = Vec::new();
        for manifest in manifests {
            let files = self.compute_versioned_files(manifest);
            let keyspace = manifest.keyspace.clone();
            match stores.get(&manifest.keyspace) {
                Some(store) if store.current_version().as_ref() != Some(&files.version) => {
                    updates.push(KeyspaceAction::Update { keyspace, files });
                }
                Some(_) => {}
                None => adds.push(KeyspaceAction::Add { keyspace, files }),
            }
        }
        updates.sort_by(|a, b| a.keyspace().cmp(b.keyspace()));
        adds.sort_by(|a, b| a.keyspace().cmp(b.keyspace()));
        updates.extend(adds);
        updates
    }

    /// Admit changes in order while the peak footprint fits `capacity`; hold back the rest.
    ///
    /// A change that adds no files to the footprint always fits, even when the
    /// footprint is already over `capacity`: applying it cannot grow the peak,
    /// and its cutover may free space.
    ///
    /// The peak footprint is the union (by checksum) of files currently
    /// tracked by stores and files of the admitted changes. Files may be
    /// dropped from the CAS only after cutover, so we compare the peak — not
    /// the steady state — against `capacity`.
    fn admit_within_budget(
        changes: Vec<KeyspaceAction>,
        stores: &HashMap<String, Arc<KeyspaceStore>>,
        capacity: u64,
        held: &mut Vec<HeldKeyspace>,
    ) -> Vec<KeyspaceAction> {
        let mut footprint: HashSet<Sha256Digest> = HashSet::new();
        let mut peak_bytes: u64 = 0;
        for store in stores.values() {
            for (checksum, size) in store.current_files() {
                if footprint.insert(checksum) {
                    peak_bytes = peak_bytes.saturating_add(size);
                }
            }
        }
        let current_bytes = peak_bytes;

        let mut admitted = Vec::with_capacity(changes.len());
        for action in changes {
            let mut new_files: HashMap<&Sha256Digest, u64> = HashMap::new();
            if let KeyspaceAction::Add { files, .. } | KeyspaceAction::Update { files, .. } =
                &action
            {
                for file in files.all_files() {
                    if !footprint.contains(&file.checksum) {
                        new_files.entry(&file.checksum).or_insert(file.size_bytes);
                    }
                }
            }
            let required_bytes = new_files
                .values()
                .fold(peak_bytes, |total, size| total.saturating_add(*size));
            if !new_files.is_empty() && required_bytes > capacity {
                held.push(HeldKeyspace {
                    keyspace: action.keyspace().to_string(),
                    reason: HoldReason::OverBudget {
                        required_bytes,
                        available_bytes: capacity,
                    },
                });
                continue;
            }
            footprint.extend(new_files.into_keys().cloned());
            peak_bytes = required_bytes;
            admitted.push(action);
        }

        debug!(
            capacity,
            current_bytes,
            peak_bytes,
            admitted = admitted.len(),
            "Storage capacity check complete"
        );
        admitted
    }

    fn removals(
        &mut self,
        stores: &HashMap<String, Arc<KeyspaceStore>>,
        named: &HashSet<&str>,
        now: Instant,
        held: &mut Vec<HeldKeyspace>,
    ) -> Vec<String> {
        self.missing.retain(|keyspace, _| {
            stores.contains_key(keyspace) && !named.contains(keyspace.as_str())
        });

        let mut missing: Vec<(&String, &Arc<KeyspaceStore>)> = stores
            .iter()
            .filter(|(keyspace, _)| !named.contains(keyspace.as_str()))
            .collect();
        missing.sort_by(|a, b| a.0.cmp(b.0));

        let allowed = self.bulk_removal_allowance(stores.len());
        let bulk = (missing.len() > allowed).then_some(HoldReason::PendingBulkRemoval {
            missing: missing.len(),
            allowed,
        });
        let mut removals = Vec::with_capacity(missing.len());
        for (keyspace, store) in missing {
            let returned_since = |state: &Missing| {
                self.last_listed
                    .get(keyspace)
                    .is_some_and(|listed| *listed > state.since)
            };
            if self.missing.get(keyspace).is_some_and(returned_since) {
                self.missing.remove(keyspace);
            }
            let state = self
                .missing
                .entry(keyspace.clone())
                .or_insert_with(|| Missing {
                    since: now,
                    bulk: None,
                });
            if bulk.is_some() {
                state.bulk.clone_from(&bulk);
            }
            let (grace, reason) = match &state.bulk {
                Some(reason) => (self.config.removal_bulk_grace, reason.clone()),
                None => (self.config.removal_grace, HoldReason::PendingRemoval),
            };
            let missing_for = now.saturating_duration_since(state.since);
            if missing_for < grace {
                held.push(HeldKeyspace {
                    keyspace: keyspace.clone(),
                    reason,
                });
                continue;
            }
            if store.was_queried_within(crate::keyspace_store::DEFAULT_QUERY_ACTIVITY_WINDOW) {
                error!(
                    keyspace = %keyspace,
                    missing_secs = missing_for.as_secs(),
                    "Removing a keyspace that is still being read: its manifest has been gone for the removal grace period"
                );
            }
            removals.push(keyspace.clone());
        }
        removals
    }

    pub(crate) fn bulk_removal_allowance(&self, keyspaces: usize) -> usize {
        let by_percent =
            keyspaces.saturating_mul(self.config.removal_bulk_max_percent as usize) / 100;
        self.config.removal_bulk_max_keyspaces.min(by_percent)
    }

    /// Compute a VersionedFileSet from a manifest.
    ///
    /// When `local_shard_id` is configured, only files from that shard's owned
    /// slot groups are included. When `local_shard_id` is `None`
    /// (single-shard mode), all slot-group files are aggregated.
    fn compute_versioned_files(&self, manifest: &KeyspaceManifest) -> VersionedFileSet {
        let slot_groups: Vec<&SlotGroupSpec> = if let (Some(shard_id), Some(shard_count)) =
            (self.config.local_shard_id, self.config.shard_count)
        {
            manifest.owned_slot_groups(shard_id, shard_count)
        } else {
            manifest.slot_groups.iter().collect()
        };

        VersionedFileSet::with_slot_groups(
            manifest.version.clone(),
            manifest.num_slot_groups,
            slot_groups
                .into_iter()
                .map(|slot_group| {
                    VersionedSlotGroup::new(
                        slot_group.start_slot,
                        slot_group.end_slot,
                        slot_group.base.clone(),
                    )
                })
                .collect(),
        )
    }
}

impl Default for Reconciler {
    fn default() -> Self {
        Self::new()
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests;
