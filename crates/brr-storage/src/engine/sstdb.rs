use std::sync::Arc;

use bytes::Bytes;

use super::{engine_error_from_sstdb, EngineResult};

/// SSTDB-backed immutable engine snapshot.
#[derive(Clone)]
pub(crate) struct SstDbSnapshot {
    store: Arc<brr_sstdb::ReadOnlySstStore>,
}

impl SstDbSnapshot {
    pub(super) fn same_store(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.store, &other.store)
    }

    fn new(store: Arc<brr_sstdb::ReadOnlySstStore>) -> Self {
        Self { store }
    }

    pub(crate) async fn open_handle(&self) -> EngineResult<SstDbHandle> {
        Ok(SstDbHandle {
            retired: RetirementNotice::default(),
            handle: brr_sstdb::StoreHandle::open(Arc::clone(&self.store))
                .await
                .map_err(engine_error_from_sstdb)?,
        })
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) async fn open_compat_handle(&self) -> EngineResult<brr_sstdb::TokioStoreHandle> {
        brr_sstdb::TokioStoreHandle::open(Arc::clone(&self.store))
            .await
            .map_err(engine_error_from_sstdb)
    }

    pub(crate) fn file_bounds(&self) -> Vec<brr_sstdb::FileBounds<'_>> {
        self.store.file_bounds()
    }

    pub(crate) fn memory_usage(&self) -> brr_sstdb::MemoryUsage {
        self.store.memory_usage()
    }
}

/// SSTDB-backed per-thread production handle.
pub(crate) struct SstDbHandle {
    handle: brr_sstdb::StoreHandle,
    retired: RetirementNotice,
}

// Declared after `handle`: descriptors close and mappings are handed off before
// notifying. when_retired() additionally fences the background unmaps.
#[derive(Default)]
struct RetirementNotice(std::cell::RefCell<Vec<crate::access::AckSender<()>>>);

impl Drop for RetirementNotice {
    fn drop(&mut self) {
        for sender in self.0.get_mut().drain(..) {
            // A cancelled or timed-out refresh no longer needs the notice.
            let _ = sender.send(());
        }
    }
}

impl SstDbHandle {
    pub(super) fn when_retired(&self) -> futures::future::BoxFuture<'static, EngineResult<()>> {
        let (tx, rx) = crate::access::ack_channel();
        self.retired.0.borrow_mut().push(tx);
        let reclaimer = self.handle.mmap_reclaimer().cloned();
        Box::pin(async move {
            // A notice dropped unsent means nothing confirmed that the old
            // group was closed.
            rx.await.map_err(|_| {
                super::EngineError::Engine("group retirement acknowledgement dropped".into())
            })?;
            if let Some(reclaimer) = reclaimer {
                reclaimer.drain().await?;
            }
            Ok(())
        })
    }

    pub(crate) async fn get(&self, key: &[u8]) -> EngineResult<Option<Bytes>> {
        self.handle.get(key).await.map_err(engine_error_from_sstdb)
    }

    pub(crate) async fn multi_get(&self, keys: &[&[u8]]) -> EngineResult<Vec<Option<Bytes>>> {
        self.handle
            .multi_get(keys)
            .await
            .map_err(engine_error_from_sstdb)
    }

    pub(crate) async fn exists(&self, key: &[u8]) -> EngineResult<bool> {
        self.handle
            .exists(key)
            .await
            .map_err(engine_error_from_sstdb)
    }

    pub(crate) async fn scan(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
    ) -> EngineResult<Vec<(Vec<u8>, Bytes)>> {
        self.handle
            .scan(start_key, end_key, limit)
            .await
            .map_err(engine_error_from_sstdb)
    }

    pub(crate) async fn scan_positioned(
        &self,
        cursor: brr_sstdb::EngineScanCursor,
        limit: usize,
    ) -> EngineResult<brr_sstdb::PositionedScanResult> {
        self.handle
            .scan_positioned(cursor, limit)
            .await
            .map_err(engine_error_from_sstdb)
    }
}

pub(crate) async fn open_sstdb_snapshot(
    base_paths: &[std::path::PathBuf],
    options: &super::SnapshotOpenOptions,
) -> EngineResult<SstDbSnapshot> {
    let mut store = brr_sstdb::ReadOnlySstStore::open(
        base_paths,
        options.direct_io,
        options.verify_checksums,
        options.enable_mmap,
        options.use_bloom_filters,
        options.size_limits,
    )
    .await
    .map_err(engine_error_from_sstdb)?;
    store.set_bloom_filters_first(options.bloom_filters_first);
    Ok(SstDbSnapshot::new(Arc::new(store)))
}

#[cfg(test)]
mod tests;
