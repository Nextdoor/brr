//! Test-only and Tokio-compatible helpers over storage engine snapshots.

use std::collections::HashMap;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::Mutex;

use crate::access::{
    AccessError, KeyspaceAccess, KeyspaceAccessHandle, KeyspaceAccessHandles,
    KeyspaceAccessScanner, KeyspaceAccessView, KeyspaceReadHandle, KeyspaceScanState, ReadLimiter,
};
use crate::config::StorageConfig;
use crate::coordinator::Coordinator;

/// `StorageConfig` for tests that don't exercise the manifest-polling loop.
///
/// Points at a sentinel manifest URL (`file:///dev/null`) and sets the poll
/// interval high enough that the background loop will not fire during a
/// test's lifetime. Use this when the test only needs a `Coordinator` to
/// host keyspaces it populates directly (via `create_ready_store`, fixtures
/// driven from `brr-testgen`, etc.) and never asks it to reconcile from a
/// real manifest.
pub fn no_poll_storage_config(data_dir: impl Into<PathBuf>) -> StorageConfig {
    StorageConfig {
        manifest_path: "file:///dev/null".to_string(),
        data_dir: data_dir.into(),
        poll_interval_secs: 999,
        ..Default::default()
    }
}

/// `Coordinator` paired with [`no_poll_storage_config`].
///
/// Equivalent to `Coordinator::new(no_poll_storage_config(data_dir))`.
/// Returns an unwrapped `Coordinator` so callers that need an `Arc` can
/// wrap it themselves (and callers that need to chain `with_object_store`
/// or similar can do so before wrapping).
pub fn no_poll_coordinator(data_dir: impl Into<PathBuf>) -> Coordinator {
    Coordinator::new(no_poll_storage_config(data_dir))
}

/// Like [`no_poll_coordinator`] but disables the mmap page-cache fast path, so
/// every read goes through buffered io_uring. Used by benchmarks that measure
/// the io_uring scheduling path rather than resident-block borrows.
pub fn no_poll_coordinator_uring(data_dir: impl Into<PathBuf>) -> Coordinator {
    Coordinator::new(StorageConfig {
        enable_mmap: false,
        ..no_poll_storage_config(data_dir)
    })
}
use crate::engine::{
    EngineResult, KeyspaceEngineCompatHandle, KeyspaceEngineSnapshot, KeyspaceScanCursor,
    PositionedKeyspaceScanResult,
};

/// Tokio-compatible handle for tests that need to read from a keyspace engine
/// snapshot without owning a `compio` runtime.
pub enum CompatHandle {
    SstDb(KeyspaceEngineCompatHandle),
}

/// Open a Tokio-compatible handle from an immutable engine snapshot.
pub async fn open_compat_handle(snapshot: &KeyspaceEngineSnapshot) -> EngineResult<CompatHandle> {
    Ok(CompatHandle::SstDb(snapshot.open_compat_handle().await?))
}

impl CompatHandle {
    pub async fn get(&self, slot: u16, key: &[u8]) -> EngineResult<Option<Bytes>> {
        match self {
            Self::SstDb(handle) => Ok(handle.get(slot, key).await?),
        }
    }

    pub async fn multi_get(&self, slot: u16, keys: &[&[u8]]) -> EngineResult<Vec<Option<Bytes>>> {
        match self {
            Self::SstDb(handle) => Ok(handle.multi_get(slot, keys).await?),
        }
    }

    pub async fn exists(&self, slot: u16, key: &[u8]) -> EngineResult<bool> {
        match self {
            Self::SstDb(handle) => Ok(handle.exists(slot, key).await?),
        }
    }

    pub async fn scan(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
    ) -> EngineResult<Vec<(Vec<u8>, Bytes)>> {
        match self {
            Self::SstDb(handle) => Ok(handle.scan(start_key, end_key, limit).await?),
        }
    }

    pub async fn scan_positioned(
        &self,
        cursor: KeyspaceScanCursor,
        limit: usize,
    ) -> EngineResult<PositionedKeyspaceScanResult> {
        match self {
            Self::SstDb(handle) => Ok(handle.scan_positioned(cursor, limit).await?),
        }
    }
}

impl KeyspaceReadHandle for Mutex<CompatHandle> {
    fn scan_group_version(&self, cursor: KeyspaceScanCursor) -> Option<u8> {
        match &*self
            .try_lock()
            .expect("scan identity queried outside an active read")
        {
            CompatHandle::SstDb(handle) => handle.scan_group_version(cursor),
        }
    }

    async fn get(&self, slot: u16, key: &[u8]) -> EngineResult<Option<Bytes>> {
        self.lock().await.get(slot, key).await
    }

    async fn multi_get(&self, slot: u16, keys: &[&[u8]]) -> EngineResult<Vec<Option<Bytes>>> {
        self.lock().await.multi_get(slot, keys).await
    }

    async fn exists(&self, slot: u16, key: &[u8]) -> EngineResult<bool> {
        self.lock().await.exists(slot, key).await
    }

    async fn scan_positioned(
        &self,
        cursor: KeyspaceScanCursor,
        limit: usize,
    ) -> EngineResult<PositionedKeyspaceScanResult> {
        self.lock().await.scan_positioned(cursor, limit).await
    }
}

/// Tokio-compatible keyspace access facade for tests that do not run the
/// data-plane runtime.
pub struct TokioKeyspaceAccess {
    inner: KeyspaceAccessView<Arc<Mutex<CompatHandle>>>,
}

impl TokioKeyspaceAccess {
    /// Open Tokio-backed handles for the currently loaded keyspaces.
    pub async fn from_coordinator(coordinator: &Coordinator) -> EngineResult<Self> {
        let update = coordinator.access_update_for_worker(0);
        let mut update_keyspaces: Vec<_> = update.keyspaces.into_iter().collect();
        update_keyspaces.sort_by(|(lhs, _), (rhs, _)| lhs.cmp(rhs));

        let mut keyspaces = HashMap::with_capacity(update_keyspaces.len());
        for (keyspace, keyspace_update) in update_keyspaces {
            let scan_state = KeyspaceScanState::from_update_entry(&keyspace_update);
            let handle = match keyspace_update.engine_snapshot {
                Some(engine_snapshot) => Some(Arc::new(Mutex::new(
                    open_compat_handle(&engine_snapshot).await?,
                ))),
                None => None,
            };
            keyspaces.insert(
                keyspace.clone(),
                KeyspaceAccessHandle::new(
                    &keyspace,
                    handle,
                    keyspace_update.query_activity,
                    scan_state,
                ),
            );
        }

        Ok(Self {
            inner: KeyspaceAccessView::new(
                Rc::new(KeyspaceAccessHandles::new(keyspaces)),
                Rc::new(ReadLimiter::new(usize::MAX)),
            ),
        })
    }
}

impl KeyspaceAccess for TokioKeyspaceAccess {
    type Scanner<'a> = KeyspaceAccessScanner<'a, Arc<Mutex<CompatHandle>>>;

    async fn get(
        &self,
        keyspace: &str,
        slot: u16,
        key: &[u8],
    ) -> Result<Option<Bytes>, AccessError> {
        self.inner.get(keyspace, slot, key).await
    }

    async fn multi_get(
        &self,
        keyspace: &str,
        slot: u16,
        keys: &[&[u8]],
        max_batch_size: usize,
    ) -> Result<Vec<Option<Bytes>>, AccessError> {
        self.inner
            .multi_get(keyspace, slot, keys, max_batch_size)
            .await
    }

    async fn exists(
        &self,
        keyspace: &str,
        slot: u16,
        keys: &[&[u8]],
        max_batch_size: usize,
    ) -> Result<i64, AccessError> {
        self.inner
            .exists(keyspace, slot, keys, max_batch_size)
            .await
    }

    fn scan(&self, keyspace: &str) -> Option<Self::Scanner<'_>> {
        self.inner.scan(keyspace)
    }

    fn scan_entries_by_id(
        &self,
    ) -> Vec<(
        crate::access::KeyspaceIdentifier,
        String,
        crate::access::KeyspaceScanState,
    )> {
        self.inner.scan_entries_by_id()
    }
}
