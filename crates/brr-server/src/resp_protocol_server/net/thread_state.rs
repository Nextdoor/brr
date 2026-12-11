//! Per-thread state with self-refreshing keyspace access.
//!
//! Each uring thread hosts a storage-owned access cell. A background task
//! awaits commands from the coordinator's SPSC channel and asks the cell to
//! refresh when reconciliation publishes a new access update.

use std::rc::Rc;

use brr_storage::access::{EngineKeyspaceAccess, EngineKeyspaceAccessCell, KeyspaceAccessUpdate};
use brr_storage::{
    EngineError, KeyspaceAccessCommand, KeyspaceAccessRegistration, KeyspaceEngineSnapshot,
    SpscReceiver,
};
use tracing::{debug, info};

/// Per-thread state with self-refreshing keyspace access.
///
/// `!Send` — stays on the creating uring thread. Connection tasks clone the
/// current facade with `Rc::clone` (non-atomic increment) once per batch cycle.
///
/// A background detached `compio::runtime::spawn` task awaits commands from the
/// coordinator's SPSC channel and refreshes the storage-owned access cell when
/// reconciliation pushes a new update.
pub struct ThreadState {
    /// Runtime-local storage-owned access cell. Connection tasks clone the
    /// current facade once per batch; refreshes swap the cell's current facade
    /// without invalidating existing clones.
    access: EngineKeyspaceAccessCell,
}

impl ThreadState {
    /// Clone the current storage-owned read facade for one command batch.
    pub(crate) fn keyspace_access(&self) -> Rc<EngineKeyspaceAccess> {
        self.access.current()
    }

    /// Refresh keyspace access from a storage-owned update pushed by the coordinator.
    async fn refresh(
        &self,
        update: KeyspaceAccessUpdate<KeyspaceEngineSnapshot>,
    ) -> Result<(), EngineError> {
        self.access.refresh(update).await
    }
}

/// Create per-thread state from a coordinator registration and initial access update.
///
/// Opens all initial handles and signals readiness on the registration ack.
/// Returns the thread state and the SPSC receiver for the command loop.
pub(crate) async fn create_thread_state(
    thread_id: usize,
    registration: KeyspaceAccessRegistration,
    max_concurrent_reads: usize,
) -> Result<(ThreadState, SpscReceiver<KeyspaceAccessCommand>), EngineError> {
    let access_result = EngineKeyspaceAccessCell::open(
        thread_id,
        registration.initial_update,
        max_concurrent_reads,
    )
    .await;

    let ready_result = match &access_result {
        Ok(_) => Ok(()),
        Err(_) => Err(EngineError::Engine("failed to open initial handles".into())),
    };
    let _ = registration.ready_tx.send(ready_result);

    let access = access_result?;

    let state = ThreadState { access };

    Ok((state, registration.cmd_rx))
}

/// Background command loop: awaits commands from the coordinator's SPSC
/// channel and processes them.
///
/// Currently handles `Refresh` commands by refreshing the storage-owned access
/// cell and reporting the result back on the bundled acknowledgement sender.
pub(super) async fn command_loop(
    thread_state: Rc<ThreadState>,
    mut cmd_rx: SpscReceiver<KeyspaceAccessCommand>,
    thread_id: usize,
) {
    debug!("uring thread {thread_id}: command loop started");

    while let Some(cmd) = cmd_rx.recv().await {
        match cmd {
            KeyspaceAccessCommand::PrepareActivation {
                keyspace,
                target,
                done,
            } => {
                let result = thread_state
                    .access
                    .prepare_activation(keyspace, target)
                    .await;
                // Coordinator may have timed out; ignore send failure.
                let _ = done.send(result);
            }
            KeyspaceAccessCommand::ReleasePrepared { keyspace, done } => {
                thread_state.access.release_prepared(&keyspace);
                // Coordinator may have timed out; ignore send failure.
                let _ = done.send(Ok(()));
            }
            KeyspaceAccessCommand::Refresh { update, done } => {
                let result = thread_state.refresh(update).await;
                // Coordinator may have timed out; ignore send failure.
                let _ = done.send(result);
            }
        }
    }

    info!("uring thread {thread_id}: command channel closed, stopping command loop");
}

#[cfg(test)]
mod tests;
