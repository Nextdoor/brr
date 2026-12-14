use super::is_trivial_after;

#[test]
fn exact_literal_tail_is_not_trivial() {
    assert!(!is_trivial_after(b"myns", 4));
    assert!(!is_trivial_after(b"ns:", 3));
}

#[test]
fn one_or_more_stars_after_literal_prefix_is_trivial() {
    assert!(is_trivial_after(b"myns*", 4));
    assert!(is_trivial_after(b"ns:**", 3));
}

#[test]
fn mixed_tail_is_not_trivial() {
    assert!(!is_trivial_after(b"ns:*a", 3));
    assert!(!is_trivial_after(b"ns:?", 3));
}

/// Model two groups with independent generations and two keys each. Exercises
/// the real storage access facade and RESP cursor encoding, without SST I/O.
struct ProgressiveGroups;

impl brr_storage::access::KeyspaceReadHandle for ProgressiveGroups {
    fn scan_group_version(&self, cursor: brr_storage::KeyspaceScanCursor) -> Option<u8> {
        Some([3, 7][cursor.into_parts().0 as usize])
    }
    async fn get(&self, _: u16, _: &[u8]) -> brr_storage::EngineResult<Option<bytes::Bytes>> {
        unreachable!()
    }
    async fn multi_get(
        &self,
        _: u16,
        _: &[&[u8]],
    ) -> brr_storage::EngineResult<Vec<Option<bytes::Bytes>>> {
        unreachable!()
    }
    async fn exists(&self, _: u16, _: &[u8]) -> brr_storage::EngineResult<bool> {
        unreachable!()
    }
    async fn scan_positioned(
        &self,
        cursor: brr_storage::KeyspaceScanCursor,
        limit: usize,
    ) -> brr_storage::EngineResult<brr_storage::PositionedKeyspaceScanResult> {
        let (group, position) = cursor.into_parts();
        let mut index = usize::from(group) * 2 + position.to_raw() as usize;
        let mut keys = Vec::new();
        while index < 4 && keys.len() < limit {
            keys.push(format!("g{}k{}", index / 2, index % 2).into_bytes());
            index += 1;
        }
        let next = (index < 4).then(|| {
            brr_storage::KeyspaceScanCursor::from_parts(
                (index / 2) as u8,
                brr_storage::access::EngineScanCursor::from_raw((index % 2) as u64),
            )
        });
        Ok(brr_storage::PositionedKeyspaceScanResult { keys, next })
    }
}

#[tokio::test]
#[cfg_attr(
    miri,
    ignore = "builds a Coordinator, which reads the host's cgroup CPU limits"
)]
async fn progressive_scan_uses_resume_groups_generation_for_both_scan_modes() {
    use crate::resp_protocol_server::test_helpers::{
        as_array, bulk_string, default_addr, make_state,
    };
    use brr_storage::access::*;
    use std::collections::HashMap;
    use std::rc::Rc;
    use std::sync::{atomic::AtomicBool, Arc};
    let state = make_state(
        crate::topology::TopologyManager::new(None, default_addr()).unwrap(),
        0,
    );
    let entry = KeyspaceAccessHandle::new(
        "ks",
        Some(ProgressiveGroups),
        QueryActivityTracker::new(Arc::new(AtomicBool::new(false))),
        KeyspaceScanState {
            keyspace_identifier: KeyspaceIdentifier::new(1),
            snapshot_identifier: SnapshotIdentifier::new(35),
        },
    );
    let access = KeyspaceAccessView::new(
        Rc::new(KeyspaceAccessHandles::new(HashMap::from([(
            "ks".into(),
            entry,
        )]))),
        Rc::new(ReadLimiter::new(8)),
    );
    for pattern in [None, Some(b"ks:*".as_slice()), Some(b"k*".as_slice())] {
        let first = super::execute_scan(&state, b"0", pattern, Some(2), &access).await;
        let first = as_array(&first);
        let wire_cursor = bulk_string(&first[0]);
        let decoded = super::ScanCursor::decode(wire_cursor.as_bytes())
            .unwrap()
            .unwrap();
        assert_eq!(
            decoded.version, 7,
            "cursor points at group 1, not the last returned group"
        );
        assert_eq!(decoded.keyspace_cursor.into_parts().0, 1);
        let second =
            super::execute_scan(&state, wire_cursor.as_bytes(), pattern, Some(1), &access).await;
        assert_eq!(bulk_string(&as_array(&as_array(&second)[1])[0]), "ks:g1k0");
        // A replacement of group 1 must restart group 1 without re-reading group 0.
        let stale = super::ScanCursor {
            keyspace_id: 1,
            version: 6,
            keyspace_cursor: KeyspaceScanCursor::from_parts(1, EngineScanCursor::from_raw(1)),
        }
        .encode();
        let restarted = super::execute_scan(&state, &stale, pattern, Some(1), &access).await;
        assert_eq!(
            bulk_string(&as_array(&as_array(&restarted)[1])[0]),
            "ks:g1k0"
        );
    }
}
