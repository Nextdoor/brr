//! Complete preparation followed by incremental publication. The coordinator owns pacing.
use super::*;
use crate::KeyspaceEngineSnapshot;
use std::collections::{HashSet, VecDeque};

pub(crate) struct PreparedActivation {
    pub(crate) target: VersionedFileSet,
    pub(crate) snapshot: KeyspaceEngineSnapshot,
    active: VersionedFileSet,
    pending: VecDeque<usize>,
    pub(crate) completed: usize,
    pub(crate) total: usize,
    started: Instant,
    // Records activation duration on completion, failure, or cancellation.
    _activation_timer: PhaseTimer,
}

impl PreparedActivation {
    pub(crate) fn is_complete(&self) -> bool {
        self.pending.is_empty()
    }
}

fn storage_error(message: impl Into<String>) -> UpdateError {
    UpdateError::Storage(crate::error::Error::Storage(message.into()))
}

fn same_files(a: &[FileInfo], b: &[FileInfo]) -> bool {
    let identities = |files: &[FileInfo]| -> HashSet<_> {
        files
            .iter()
            .map(|f| (f.checksum.clone(), f.size_bytes))
            .collect()
    };
    identities(a) == identities(b)
}

impl KeyspaceStore {
    pub(crate) fn set_progressive_activation(&mut self, enabled: bool) {
        self.progressive_activation = enabled;
    }

    pub(crate) async fn prepare_activation(
        &self,
        target: &VersionedFileSet,
    ) -> Result<PreparedActivation, UpdateError> {
        self.begin_update();
        let result = self.prepare_activation_inner(target).await;
        {
            let _cleanup_timer = PhaseTimer::new(self.update_metrics.phase_cleanup());
            self.content_store.clear_staging();
        }
        if let Err(error) = &result {
            self.update_metrics.record_failure(error.failure_reason());
            self.fail_update(
                DEFAULT_DEGRADED_THRESHOLD,
                &error.to_string(),
                Some(&target.version),
            );
        }
        result
    }

    async fn prepare_activation_inner(
        &self,
        target: &VersionedFileSet,
    ) -> Result<PreparedActivation, UpdateError> {
        let active =
            self.active_fileset.read().unwrap().clone().ok_or_else(|| {
                storage_error("progressive activation requires an existing version")
            })?;
        let layout = |files: &VersionedFileSet| -> Vec<_> {
            files
                .slot_groups
                .iter()
                .map(|g| (g.start_slot, g.end_slot))
                .collect()
        };
        if active.num_slot_groups != target.num_slot_groups || layout(&active) != layout(target) {
            return Err(storage_error(
                "progressive activation requires unchanged slot-group count and local assignment",
            ));
        }
        let pending: VecDeque<_> = active
            .slot_groups
            .iter()
            .zip(&target.slot_groups)
            .enumerate()
            .filter_map(|(i, (old, new))| (!same_files(&old.base, &new.base)).then_some(i))
            .collect();
        let mut snapshot = self
            .prepare_snapshot(target, super::super::downloader::DownloadMode::SteadyState)
            .await?;
        let source = self
            .published_snapshot()
            .ok_or_else(|| storage_error("missing serving snapshot"))?;
        let changed: Vec<_> = pending
            .iter()
            .map(|&i| {
                slot_to_group(
                    u32::from(target.slot_groups[i].start_slot),
                    target.num_slot_groups,
                )
            })
            .collect();
        snapshot
            .prepare_progressive_target(&source.engine_snapshot, &changed)
            .map_err(|e| storage_error(e.to_string()))?;
        // Protect every prepared file before any intermediate GC can run.
        let mut live = active.all_files();
        live.extend(target.all_files());
        let mut seen = HashSet::new();
        live.retain(|file| seen.insert(file.checksum.clone()));
        self.set_current_files(&live);
        self.advance_phase(UpdatePhase::Activating);
        self.state.write().unwrap().activation = Some(crate::keyspace_store::ActivationProgress {
            source_version: active.version.clone(),
            target_version: target.version.clone(),
            completed_groups: 0,
            total_groups: pending.len(),
            elapsed_seconds: 0.0,
            started: Instant::now(),
        });
        Ok(PreparedActivation {
            total: pending.len(),
            pending,
            target: target.clone(),
            snapshot,
            active,
            completed: 0,
            started: Instant::now(),
            _activation_timer: PhaseTimer::new(self.update_metrics.phase_activating()),
        })
    }

    /// Publish one mixed view. Completion is recorded only after worker retirement/GC.
    pub(crate) fn activate_next_group(
        &self,
        activation: &mut PreparedActivation,
    ) -> crate::EngineResult<VersionedFileSet> {
        let i = *activation
            .pending
            .front()
            .ok_or_else(|| crate::EngineError::Engine("activation has no pending group".into()))?;
        let group = activation.target.slot_groups[i].clone();
        let group_idx = slot_to_group(
            u32::from(group.start_slot),
            activation.target.num_slot_groups,
        );
        let source = self.published_snapshot().ok_or_else(|| {
            crate::EngineError::Engine("prepared source is no longer published".into())
        })?;
        let snapshot = source
            .engine_snapshot
            .activate_group(&activation.snapshot, group_idx)?;
        activation.pending.pop_front();
        let memory = snapshot.memory_usage();
        activation.active.slot_groups[i] = group.clone();
        let mut live = activation.active.all_files();
        live.extend(activation.target.all_files());
        let mut seen = HashSet::new();
        live.retain(|file| seen.insert(file.checksum.clone()));
        self.set_current_files(&live);
        self.rotate_version_layouts(&activation.active);
        *self.active_fileset.write().unwrap() = Some(activation.active.clone());
        self.publish_engine_snapshot(snapshot);
        self.update_metrics.memory_usage().set(
            memory.index_bytes,
            memory.bloom_filter_bytes,
            memory.compression_dict_bytes,
        );
        Ok(VersionedFileSet::with_slot_groups(
            activation.target.version.clone(),
            activation.target.num_slot_groups,
            vec![group],
        ))
    }

    pub(crate) fn acknowledge_activation(&self, activation: &mut PreparedActivation) {
        activation.completed += 1;
        if let Some(progress) = &mut self.state.write().unwrap().activation {
            progress.completed_groups = activation.completed;
        }
        tracing::info!(keyspace = %self.keyspace, target_version = %activation.target.version,
            completed_groups = activation.completed, total_groups = activation.total,
            elapsed_seconds = activation.started.elapsed().as_secs_f64(), "Progressive activation advanced");
    }

    pub(crate) fn complete_activation(&self, activation: &PreparedActivation) {
        self.set_current_version(activation.target.version.clone());
        self.set_current_files(&activation.target.all_files());
        *self.active_fileset.write().unwrap() = Some(activation.target.clone());
        self.complete_update();
        self.update_metrics.record_success();
        tracing::info!(keyspace = %self.keyspace, target_version = %activation.target.version,
            total_groups = activation.total, elapsed_seconds = activation.started.elapsed().as_secs_f64(),
            "Progressive activation complete");
    }
}
