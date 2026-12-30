use super::ReadLimiter;

use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

/// Waker that counts how many times it was woken.
struct CountingWake {
    wakes: AtomicUsize,
}

impl Wake for CountingWake {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
    }
}

fn counting_waker() -> (Waker, Arc<CountingWake>) {
    let inner = Arc::new(CountingWake {
        wakes: AtomicUsize::new(0),
    });
    (Waker::from(Arc::clone(&inner)), inner)
}

fn poll_once<F: Future>(fut: &mut Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
    fut.as_mut().poll(&mut Context::from_waker(waker))
}

use std::pin::Pin;

#[test]
fn test_uncontended_acquire_is_immediate() {
    let limiter = ReadLimiter::new(2);
    let (waker, _) = counting_waker();

    let mut a = pin!(limiter.acquire());
    let pa = match poll_once(&mut a, &waker) {
        Poll::Ready(permit) => permit,
        Poll::Pending => panic!("first acquire must be immediate"),
    };
    let mut b = pin!(limiter.acquire());
    let _pb = match poll_once(&mut b, &waker) {
        Poll::Ready(permit) => permit,
        Poll::Pending => panic!("second acquire must be immediate"),
    };

    // Cap reached: third acquire queues.
    let mut c = pin!(limiter.acquire());
    assert!(poll_once(&mut c, &waker).is_pending());

    drop(pa);
    assert!(poll_once(&mut c, &waker).is_ready());
}

#[test]
fn test_release_wakes_front_waiter_fifo() {
    let limiter = ReadLimiter::new(1);
    let (waker_a, _) = counting_waker();
    let (waker_b, wake_b) = counting_waker();
    let (waker_c, wake_c) = counting_waker();

    let mut a = pin!(limiter.acquire());
    let pa = match poll_once(&mut a, &waker_a) {
        Poll::Ready(permit) => permit,
        Poll::Pending => panic!("first acquire must be immediate"),
    };

    let mut b = pin!(limiter.acquire());
    assert!(poll_once(&mut b, &waker_b).is_pending());
    let mut c = pin!(limiter.acquire());
    assert!(poll_once(&mut c, &waker_c).is_pending());

    drop(pa);
    // Release wakes the front waiter (b), not c.
    assert_eq!(wake_b.wakes.load(Ordering::SeqCst), 1);
    assert_eq!(wake_c.wakes.load(Ordering::SeqCst), 0);

    // c polled out of order (spurious wake): must stay queued behind b.
    assert!(poll_once(&mut c, &waker_c).is_pending());
    // b claims the permit; c is not yet servable.
    let pb = match poll_once(&mut b, &waker_b) {
        Poll::Ready(permit) => permit,
        Poll::Pending => panic!("front waiter must claim the released permit"),
    };
    assert!(poll_once(&mut c, &waker_c).is_pending());

    drop(pb);
    assert!(poll_once(&mut c, &waker_c).is_ready());
}

#[test]
fn test_surplus_permit_wakes_the_next_waiter() {
    let limiter = ReadLimiter::new(2);
    let (waker, _) = counting_waker();
    let (waker_c, wake_c) = counting_waker();
    let (waker_d, wake_d) = counting_waker();

    let mut a = pin!(limiter.acquire());
    let mut b = pin!(limiter.acquire());
    let Poll::Ready(pa) = poll_once(&mut a, &waker) else {
        panic!("first acquire must be immediate");
    };
    let Poll::Ready(pb) = poll_once(&mut b, &waker) else {
        panic!("second acquire must be immediate");
    };
    let mut c = pin!(limiter.acquire());
    let mut d = pin!(limiter.acquire());
    assert!(poll_once(&mut c, &waker_c).is_pending());
    assert!(poll_once(&mut d, &waker_d).is_pending());

    // Both releases find c at the front, so neither wakes d.
    drop(pa);
    drop(pb);
    assert_eq!(wake_c.wakes.load(Ordering::SeqCst), 2);
    assert_eq!(wake_d.wakes.load(Ordering::SeqCst), 0);

    // c takes one permit and must pass the wakeup on for the other.
    let pc = poll_once(&mut c, &waker_c);
    assert!(pc.is_ready());
    assert_eq!(wake_d.wakes.load(Ordering::SeqCst), 1);
    assert!(poll_once(&mut d, &waker_d).is_ready());
}

#[test]
fn test_queued_waiter_is_woken_through_its_latest_waker() {
    let limiter = ReadLimiter::new(1);
    let (old_waker, old_wake) = counting_waker();
    let (new_waker, new_wake) = counting_waker();

    let mut a = pin!(limiter.acquire());
    let Poll::Ready(pa) = poll_once(&mut a, &old_waker) else {
        panic!("first acquire must be immediate");
    };
    let mut b = pin!(limiter.acquire());
    assert!(poll_once(&mut b, &old_waker).is_pending());
    assert!(poll_once(&mut b, &new_waker).is_pending());

    drop(pa);
    assert_eq!(new_wake.wakes.load(Ordering::SeqCst), 1);
    assert_eq!(old_wake.wakes.load(Ordering::SeqCst), 0);
}

#[test]
fn test_newcomer_does_not_barge_past_queue() {
    let limiter = ReadLimiter::new(1);
    let (waker, _) = counting_waker();

    let mut a = pin!(limiter.acquire());
    let pa = match poll_once(&mut a, &waker) {
        Poll::Ready(permit) => permit,
        Poll::Pending => panic!("first acquire must be immediate"),
    };
    let mut b = pin!(limiter.acquire());
    assert!(poll_once(&mut b, &waker).is_pending());

    drop(pa);
    // A permit is free, but a fresh acquire must queue behind b.
    let mut c = pin!(limiter.acquire());
    assert!(poll_once(&mut c, &waker).is_pending());
    assert!(poll_once(&mut b, &waker).is_ready());
}

#[test]
fn test_cancelled_waiter_hands_wakeup_to_next() {
    let limiter = ReadLimiter::new(1);
    let (waker_a, _) = counting_waker();
    let (waker_b, _) = counting_waker();
    let (waker_c, wake_c) = counting_waker();

    let mut a = pin!(limiter.acquire());
    let pa = match poll_once(&mut a, &waker_a) {
        Poll::Ready(permit) => permit,
        Poll::Pending => panic!("first acquire must be immediate"),
    };

    let mut b = Box::pin(limiter.acquire());
    assert!(poll_once(&mut b.as_mut(), &waker_b).is_pending());
    let mut c = pin!(limiter.acquire());
    assert!(poll_once(&mut c, &waker_c).is_pending());

    // Release wakes b... which is then cancelled before it can claim. The
    // wakeup must cascade to c rather than stranding the permit.
    drop(pa);
    drop(b);
    assert_eq!(wake_c.wakes.load(Ordering::SeqCst), 1);
    assert!(poll_once(&mut c, &waker_c).is_ready());
}

#[test]
fn test_cancelled_waiter_before_release_is_skipped() {
    let limiter = ReadLimiter::new(1);
    let (waker, _) = counting_waker();

    let mut a = pin!(limiter.acquire());
    let pa = match poll_once(&mut a, &waker) {
        Poll::Ready(permit) => permit,
        Poll::Pending => panic!("first acquire must be immediate"),
    };

    let mut b = Box::pin(limiter.acquire());
    assert!(poll_once(&mut b.as_mut(), &waker).is_pending());
    let mut c = pin!(limiter.acquire());
    assert!(poll_once(&mut c, &waker).is_pending());

    drop(b); // cancel while still queued, before any release
    drop(pa);
    assert!(poll_once(&mut c, &waker).is_ready());
}

#[test]
fn test_dropping_unclaimed_permit_restores_capacity() {
    let limiter = ReadLimiter::new(1);
    let (waker, _) = counting_waker();

    for _ in 0..3 {
        let mut a = pin!(limiter.acquire());
        match poll_once(&mut a, &waker) {
            Poll::Ready(permit) => drop(permit),
            Poll::Pending => panic!("permit must be reusable after drop"),
        }
    }
}

// ---------------------------------------------------------------------------
// keyspace.key.read attribution
// ---------------------------------------------------------------------------

use std::collections::HashMap;
use std::rc::Rc;
use std::sync::atomic::AtomicBool;

use bytes::Bytes;

use super::{
    EngineResult, KeyspaceAccess, KeyspaceAccessHandle, KeyspaceAccessHandles, KeyspaceAccessView,
    KeyspaceIdentifier, KeyspaceReadHandle, KeyspaceScanCursor, KeyspaceScanState,
    PositionedKeyspaceScanResult, QueryActivityTracker, SnapshotIdentifier,
};

/// In-memory read handle: a key is a hit iff it's in `values`.
struct FakeHandle {
    values: HashMap<Vec<u8>, Bytes>,
}

impl KeyspaceReadHandle for FakeHandle {
    async fn get(&self, _slot: u16, key: &[u8]) -> EngineResult<Option<Bytes>> {
        Ok(self.values.get(key).cloned())
    }

    async fn multi_get(&self, _slot: u16, keys: &[&[u8]]) -> EngineResult<Vec<Option<Bytes>>> {
        Ok(keys.iter().map(|k| self.values.get(*k).cloned()).collect())
    }

    async fn exists(&self, _slot: u16, key: &[u8]) -> EngineResult<bool> {
        Ok(self.values.contains_key(key))
    }

    async fn scan_positioned(
        &self,
        _cursor: KeyspaceScanCursor,
        _limit: usize,
    ) -> EngineResult<PositionedKeyspaceScanResult> {
        Ok(PositionedKeyspaceScanResult {
            keys: Vec::new(),
            next: None,
        })
    }
}

fn test_handle(keyspace: &str, handle: Option<FakeHandle>) -> KeyspaceAccessHandle<FakeHandle> {
    KeyspaceAccessHandle::new(
        keyspace,
        handle,
        QueryActivityTracker::new(Arc::new(AtomicBool::new(false))),
        KeyspaceScanState {
            keyspace_identifier: KeyspaceIdentifier::new(1),
            snapshot_identifier: SnapshotIdentifier::new(0),
        },
    )
}

/// The facade attributes one `keyspace.key.read{result}` sample per key:
/// GET/MGET/EXISTS outcomes on a loaded keyspace, every key a miss on a
/// configured-but-unloaded keyspace, and nothing at all for a keyspace this
/// view doesn't serve (its name is client data — counting it would be
/// unbounded label cardinality).
#[test]
fn key_reads_attribute_hits_and_misses_per_keyspace() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    metrics::with_local_recorder(&recorder, || {
        brr_metrics::data_plane::install();

        let mut values = HashMap::new();
        values.insert(b"k1".to_vec(), Bytes::from_static(b"v1"));
        values.insert(b"k2".to_vec(), Bytes::from_static(b"v2"));

        let mut keyspaces = HashMap::new();
        keyspaces.insert(
            "attr-loaded".to_string(),
            test_handle("attr-loaded", Some(FakeHandle { values })),
        );
        keyspaces.insert(
            "attr-unloaded".to_string(),
            test_handle("attr-unloaded", None),
        );
        let view = KeyspaceAccessView::new(
            Rc::new(KeyspaceAccessHandles::new(keyspaces)),
            Rc::new(ReadLimiter::new(4)),
        );

        // Pick up the freshly registered slots before recording.
        brr_metrics::data_plane::drain_current_thread();

        futures::executor::block_on(async {
            // GET: one hit, one miss.
            assert!(view.get("attr-loaded", 0, b"k1").await.unwrap().is_some());
            assert!(view.get("attr-loaded", 0, b"nope").await.unwrap().is_none());

            // MGET across two chunks (batch size 2): two hits, one miss.
            let keys: [&[u8]; 3] = [b"k1", b"nope", b"k2"];
            let vals = view.multi_get("attr-loaded", 0, &keys, 2).await.unwrap();
            assert_eq!(vals.iter().filter(|v| v.is_some()).count(), 2);

            // EXISTS: one hit, one miss.
            let keys: [&[u8]; 2] = [b"k2", b"nope"];
            assert_eq!(view.exists("attr-loaded", 0, &keys, 16).await.unwrap(), 1);

            // Configured but unloaded: the client sees misses, and every key
            // counts as one.
            assert!(view.get("attr-unloaded", 0, b"k1").await.unwrap().is_none());
            let keys: [&[u8]; 2] = [b"a", b"b"];
            let vals = view.multi_get("attr-unloaded", 0, &keys, 16).await.unwrap();
            assert!(vals.iter().all(Option::is_none));
            let keys: [&[u8]; 1] = [b"c"];
            assert_eq!(view.exists("attr-unloaded", 0, &keys, 16).await.unwrap(), 0);

            // Unknown keyspace: a miss to the client, never counted.
            assert!(view.get("attr-unknown", 0, b"x").await.unwrap().is_none());
        });

        brr_metrics::data_plane::drain_current_thread();
        brr_metrics::data_plane::publish();

        let mut counts: HashMap<(String, String), u64> = HashMap::new();
        for (key, _, _, value) in snapshotter.snapshot().into_vec() {
            if key.key().name() != "keyspace.key.read" {
                continue;
            }
            let label = |name: &str| {
                key.key()
                    .labels()
                    .find(|l| l.key() == name)
                    .map(|l| l.value().to_string())
                    .unwrap()
            };
            if let DebugValue::Counter(v) = value {
                counts.insert((label("keyspace"), label("result")), v);
            }
        }
        let read = |ks: &str, result: &str| {
            counts
                .get(&(ks.to_string(), result.to_string()))
                .copied()
                .unwrap_or(0)
        };

        assert_eq!(read("attr-loaded", "hit"), 4, "GET 1 + MGET 2 + EXISTS 1");
        assert_eq!(read("attr-loaded", "miss"), 3, "one per command");
        assert_eq!(read("attr-unloaded", "hit"), 0);
        assert_eq!(
            read("attr-unloaded", "miss"),
            4,
            "GET 1 + MGET 2 + EXISTS 1, all misses without a loaded handle"
        );
        assert!(
            counts.keys().all(|(ks, _)| ks != "attr-unknown"),
            "an unserved keyspace name must produce no series"
        );
    });
}
