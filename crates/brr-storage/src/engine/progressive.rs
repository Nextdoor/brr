//! Snapshot composition and runtime-local handle reuse for progressive updates.
use super::*;
use crate::manifest::VersionedFileSet;

#[derive(Clone)]
pub(super) struct ProgressiveScan {
    groups: Vec<usize>,
    generations: Vec<u64>,
}

fn same_snapshot(a: &Option<SstDbSnapshot>, b: &Option<SstDbSnapshot>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => a.same_store(b),
        (None, None) => true,
        _ => false,
    }
}

impl KeyspaceEngineSnapshot {
    pub(super) fn scan_indices(&self) -> Vec<usize> {
        self.progressive_scan.as_ref().map_or_else(
            || {
                self.groups
                    .iter()
                    .enumerate()
                    .filter_map(|(i, s)| s.as_ref().map(|_| i))
                    .collect()
            },
            |scan| scan.groups.clone(),
        )
    }

    pub(crate) fn enable_progressive_scan(&mut self, files: &VersionedFileSet) -> EngineResult<()> {
        let groups: Vec<_> = files
            .slot_groups
            .iter()
            .map(|group| slot_to_group(u32::from(group.start_slot), files.num_slot_groups))
            .collect();
        // The existing wire cursor reserves seven bits for the local ordinal.
        if groups.len() > 128 {
            return Err(EngineError::Engine("progressive activation supports at most 128 local slot groups (SCAN cursor capacity)".into()));
        }
        self.progressive_scan = Some(Arc::new(ProgressiveScan {
            groups,
            generations: vec![1; self.groups.len()],
        }));
        Ok(())
    }

    pub(crate) fn prepare_progressive_target(
        &mut self,
        source: &Self,
        changed: &[usize],
    ) -> EngineResult<()> {
        let Some(scan) = &source.progressive_scan else {
            return Err(EngineError::Engine(
                "source snapshot has no progressive scan layout".into(),
            ));
        };
        if self.num_slot_groups != source.num_slot_groups
            || self.scan_indices() != source.scan_indices()
        {
            return Err(EngineError::Engine(
                "progressive activation requires an unchanged slot-group layout".into(),
            ));
        }
        let mut scan = (**scan).clone();
        let groups = Arc::make_mut(&mut self.groups);
        for (i, group) in groups.iter_mut().enumerate() {
            if changed.contains(&i) {
                scan.generations[i] = scan.generations[i].wrapping_add(1);
            } else {
                *group = source.groups[i].clone();
            }
        }
        self.progressive_scan = Some(Arc::new(scan));
        Ok(())
    }

    pub(crate) fn activate_group(&self, target: &Self, group: usize) -> EngineResult<Self> {
        let invalid =
            || EngineError::Engine("activation requires matching prepared layouts".into());
        let source_scan = self.progressive_scan.as_ref().ok_or_else(invalid)?;
        let target_scan = target.progressive_scan.as_ref().ok_or_else(invalid)?;
        if self.num_slot_groups != target.num_slot_groups
            || source_scan.groups != target_scan.groups
            || !source_scan.groups.contains(&group)
        {
            return Err(invalid());
        }
        let mut next = self.clone();
        Arc::make_mut(&mut next.groups)[group] = target.groups[group].clone();
        let mut scan = (**source_scan).clone();
        scan.generations[group] = target_scan.generations[group];
        next.progressive_scan = Some(Arc::new(scan));
        Ok(next)
    }

    pub(crate) fn is_progressive(&self) -> bool {
        self.progressive_scan.is_some()
    }

    /// Open each changed group once during preparation; share unchanged handles.
    pub(crate) async fn prepare_handle(
        &self,
        old: Option<&KeyspaceEngineHandle>,
    ) -> EngineResult<KeyspaceEngineHandle> {
        let mut groups = Vec::with_capacity(self.groups.len());
        for (i, snapshot) in self.groups.iter().enumerate() {
            let group = match snapshot {
                None => None,
                Some(snapshot) => {
                    if let Some(old) = old.filter(|old| {
                        old.snapshots
                            .get(i)
                            .and_then(Option::as_ref)
                            .is_some_and(|old| old.same_store(snapshot))
                    }) {
                        old.groups[i].clone()
                    } else {
                        Some(Rc::new(snapshot.open_handle().await?))
                    }
                }
            };
            groups.push(group);
        }
        Ok(KeyspaceEngineHandle {
            num_slot_groups: self.num_slot_groups,
            groups,
            snapshots: self.groups.clone(),
            progressive_scan: self.progressive_scan.clone(),
            scan_group_indices: self.scan_indices(),
        })
    }

    /// Publication only composes handles already opened on this worker.
    pub(crate) fn compose_handle(
        &self,
        old: Option<&KeyspaceEngineHandle>,
        prepared: Option<&KeyspaceEngineHandle>,
    ) -> EngineResult<KeyspaceEngineHandle> {
        let mut groups = Vec::with_capacity(self.groups.len());
        for (i, snapshot) in self.groups.iter().enumerate() {
            if snapshot.is_none() {
                groups.push(None);
                continue;
            }
            let handle = [old, prepared]
                .into_iter()
                .flatten()
                .find(|handle| {
                    handle
                        .snapshots
                        .get(i)
                        .is_some_and(|s| same_snapshot(s, snapshot))
                })
                .ok_or_else(|| {
                    EngineError::Engine(format!("slot group {i} has no prepared handle"))
                })?;
            groups.push(handle.groups[i].clone());
        }
        Ok(KeyspaceEngineHandle {
            num_slot_groups: self.num_slot_groups,
            groups,
            snapshots: self.groups.clone(),
            progressive_scan: self.progressive_scan.clone(),
            scan_group_indices: self.scan_indices(),
        })
    }
}

impl KeyspaceEngineHandle {
    pub(crate) fn retire_replaced(
        &self,
        next: Option<&KeyspaceEngineHandle>,
    ) -> Vec<futures::future::BoxFuture<'static, EngineResult<()>>> {
        self.groups
            .iter()
            .enumerate()
            .filter_map(|(i, handle)| {
                let handle = handle.as_ref()?;
                if next
                    .and_then(|next| next.groups.get(i))
                    .and_then(Option::as_ref)
                    .is_some_and(|next| Rc::ptr_eq(handle, next))
                {
                    return None;
                }
                Some(handle.when_retired())
            })
            .collect()
    }

    pub(crate) fn scan_group_version(&self, cursor: KeyspaceScanCursor) -> Option<u8> {
        group_version(self.progressive_scan.as_deref(), cursor)
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl KeyspaceEngineCompatHandle {
    pub(crate) fn scan_group_version(&self, cursor: KeyspaceScanCursor) -> Option<u8> {
        group_version(self.progressive_scan.as_deref(), cursor)
    }
}

fn group_version(scan: Option<&ProgressiveScan>, cursor: KeyspaceScanCursor) -> Option<u8> {
    scan.map(|scan| {
        let ordinal = cursor.into_parts().0 as usize;
        scan.groups
            .get(ordinal)
            .map_or(0, |&group| (scan.generations[group] & 31) as u8)
    })
}
