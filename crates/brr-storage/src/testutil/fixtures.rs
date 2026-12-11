//! Test fixtures and helper functions for creating test data.

use brr_protocol::compute_slot;
use bytes::Bytes;

use crate::keyspace_store::KeyspaceStore;
use crate::manifest::Sha256Digest;
use crate::test_support::open_compat_handle;

/// Create a valid SHA256 checksum string (for use with `FileInfo::new()`).
#[allow(dead_code)]
pub fn make_checksum() -> String {
    "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890".to_string()
}

/// Create a valid SHA256 digest.
#[allow(dead_code)]
pub fn make_digest() -> Sha256Digest {
    Sha256Digest::from_hex("abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890")
        .unwrap()
}

/// Create a JSON string for a test manifest.
pub fn make_manifest_json(keyspace: &str) -> String {
    format!(
        r#"{{
            "keyspace": "{}",
            "version": "v1",
            "num_slot_groups": 1,
            "slot_groups": [{{
                "start_slot": 0,
                "end_slot": 16383,
                "base": [{{
                    "path": "s3://bucket/{}/data.sst",
                    "checksum": "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
                    "size_bytes": 1000
                }}]
            }}]
        }}"#,
        keyspace, keyspace
    )
}

fn map_engine_err(e: crate::EngineError) -> crate::Error {
    match e {
        crate::EngineError::Io(io) => crate::Error::Io(io),
        crate::EngineError::Engine(other) => crate::Error::Storage(other),
    }
}

/// Read a key from a `KeyspaceStore` through a Tokio-backed handle.
///
/// Tests use this to exercise the same SST reader stack without relying on a
/// second storage-layer dispatch API.
pub async fn tokio_get(store: &KeyspaceStore, key: &[u8]) -> crate::Result<Option<Bytes>> {
    store.mark_queried();
    let Some(engine_snapshot) = store.engine_snapshot() else {
        return Ok(None);
    };
    let handle = open_compat_handle(&engine_snapshot)
        .await
        .map_err(map_engine_err)?;
    let mut full_key = Vec::with_capacity(store.keyspace().len() + 1 + key.len());
    full_key.extend_from_slice(store.keyspace().as_bytes());
    full_key.push(b':');
    full_key.extend_from_slice(key);
    handle
        .get(compute_slot(&full_key), key)
        .await
        .map_err(map_engine_err)
}
