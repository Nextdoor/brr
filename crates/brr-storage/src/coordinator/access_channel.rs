//! Runtime-neutral access command channel aliases used by the coordinator.
//!
//! The concrete channel implementation lives in `crate::access` so the
//! coordinator-to-data-plane handoff does not depend on Tokio primitives.

use crate::engine::KeyspaceEngineSnapshot;

pub use crate::access::{
    ack_channel, spsc_channel, AckReceiver, AckSender, SpscReceiver, SpscSender, SpscTrySendError,
};

pub type KeyspaceAccessCommand = crate::access::KeyspaceAccessCommand<KeyspaceEngineSnapshot>;
