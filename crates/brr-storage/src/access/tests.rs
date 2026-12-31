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

/// Publishing moves counts out of rows shared by the whole process, so tests
/// that publish must not overlap.
static PUBLISHING: std::sync::Mutex<()> = std::sync::Mutex::new(());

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
    let _publishing = PUBLISHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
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

            // MGET across three chunks (batch size 2): two hits, three misses.
            let keys: [&[u8]; 5] = [b"k1", b"nope", b"k2", b"nope", b"nope"];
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
        assert_eq!(read("attr-loaded", "miss"), 5, "GET 1 + MGET 3 + EXISTS 1");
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

/// Every command marks its keyspace as queried, which is what makes the
/// keyspace worth warming, and counts once under its own name.
#[test]
fn every_command_marks_activity_and_counts_itself() {
    let _publishing = PUBLISHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let keys: [&[u8]; 2] = [b"a", b"b"];
    for cmd in ["get", "mget", "exists", "scan"] {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        // The counters are per thread.
        std::thread::scope(|scope| {
            scope.spawn(|| {
                metrics::with_local_recorder(&recorder, || {
                    brr_metrics::data_plane::install();
                    let queried = Arc::new(AtomicBool::new(false));
                    let activity = QueryActivityTracker::new(Arc::clone(&queried));
                    let keyspace = format!("activity-{cmd}");
                    let handle = KeyspaceAccessHandle::<FakeHandle>::new(
                        &keyspace,
                        None,
                        activity,
                        scan_state(1, 0),
                    );
                    let view = KeyspaceAccessView::new(
                        Rc::new(KeyspaceAccessHandles::new(HashMap::from([(
                            keyspace.clone(),
                            handle,
                        )]))),
                        Rc::new(ReadLimiter::new(1)),
                    );
                    brr_metrics::data_plane::drain_current_thread();
                    assert!(!queried.load(Ordering::Relaxed));
                    block_on(async {
                        match cmd {
                            "get" => assert!(view.get(&keyspace, 0, b"a").await.unwrap().is_none()),
                            "mget" => {
                                let values = view.multi_get(&keyspace, 0, &keys, 1).await.unwrap();
                                assert_eq!(values, [None, None]);
                            }
                            "exists" => {
                                assert_eq!(view.exists(&keyspace, 0, &keys, 1).await.unwrap(), 0);
                            }
                            _ => assert!(view.scan(&keyspace).is_some()),
                        }
                    });
                    assert!(queried.load(Ordering::Relaxed), "{cmd}");
                    brr_metrics::data_plane::drain_current_thread();
                    brr_metrics::data_plane::publish();
                });
            });
        });
        let counted: Vec<_> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, _, _, value)| {
                key.key().name() == "command.count"
                    && !matches!(value, DebugValue::Counter(0))
                    && key
                        .key()
                        .labels()
                        .any(|l| l.value() == format!("activity-{cmd}"))
            })
            .map(|(key, _, _, value)| {
                let label = key.key().labels().find(|l| l.key() == "cmd").unwrap();
                (label.value().to_string(), value)
            })
            .collect();
        assert_eq!(counted, [(cmd.to_string(), DebugValue::Counter(1))]);
    }
}

// ---------------------------------------------------------------------------
// Handles, wrappers and scan cursors
// ---------------------------------------------------------------------------

use super::{
    ack_channel, spsc_channel, AccessError, EngineKeyspaceAccessCell, EngineScanCursor,
    KeyspaceAccessUpdate, KeyspaceAccessUpdateEntry, KeyspaceScanner, PublishedKeyspaceSnapshot,
    SpscSendError, SpscTrySendError,
};
use crate::engine::{EngineError, KeyspaceEngineSnapshot, SlotGroupPaths, SnapshotOpenOptions};
use futures::executor::block_on;

/// Records which arguments reached it and answers with values derived from
/// them, so a wrapper that drops or swaps an argument is caught.
struct EchoHandle {
    group_version: Option<u8>,
    fail: bool,
}

const ECHO: EchoHandle = EchoHandle {
    group_version: None,
    fail: false,
};

impl EchoHandle {
    fn check(&self) -> EngineResult<()> {
        if self.fail {
            return Err(EngineError::Engine("disk gone".into()));
        }
        Ok(())
    }
}

impl KeyspaceReadHandle for EchoHandle {
    fn scan_group_version(&self, cursor: KeyspaceScanCursor) -> Option<u8> {
        self.group_version
            .map(|version| version + cursor.into_parts().0)
    }

    async fn get(&self, slot: u16, key: &[u8]) -> EngineResult<Option<Bytes>> {
        self.check()?;
        Ok(Some([&slot.to_be_bytes()[..], key].concat().into()))
    }

    async fn multi_get(&self, slot: u16, keys: &[&[u8]]) -> EngineResult<Vec<Option<Bytes>>> {
        self.check()?;
        // Each value also says how large its batch was.
        let head = [slot.to_be_bytes(), (keys.len() as u16).to_be_bytes()].concat();
        Ok(keys
            .iter()
            .map(|key| Some([&head[..], key].concat().into()))
            .collect())
    }

    async fn exists(&self, slot: u16, key: &[u8]) -> EngineResult<bool> {
        self.check()?;
        Ok(slot == 9 && key.starts_with(b"yes"))
    }

    async fn scan_positioned(
        &self,
        cursor: KeyspaceScanCursor,
        limit: usize,
    ) -> EngineResult<PositionedKeyspaceScanResult> {
        self.check()?;
        Ok(PositionedKeyspaceScanResult {
            keys: vec![b"key".to_vec(); limit],
            next: Some(cursor),
        })
    }
}

fn cursor(group: u8, raw: u64) -> KeyspaceScanCursor {
    KeyspaceScanCursor::from_parts(group, EngineScanCursor::from_raw(raw))
}

fn scan_state(keyspace: u16, snapshot: u64) -> KeyspaceScanState {
    KeyspaceScanState {
        keyspace_identifier: KeyspaceIdentifier::new(keyspace),
        snapshot_identifier: SnapshotIdentifier::new(snapshot),
    }
}

fn view<H>(keyspaces: Vec<(&str, Option<H>, KeyspaceScanState)>) -> KeyspaceAccessView<H> {
    let keyspaces = keyspaces
        .into_iter()
        .map(|(name, handle, state)| {
            let activity = QueryActivityTracker::new(Arc::new(AtomicBool::new(false)));
            (
                name.to_string(),
                KeyspaceAccessHandle::new(name, handle, activity, state),
            )
        })
        .collect();
    KeyspaceAccessView::new(
        Rc::new(KeyspaceAccessHandles::new(keyspaces)),
        Rc::new(ReadLimiter::new(1)),
    )
}

#[test]
fn shared_handles_forward_every_call_unchanged() {
    async fn check(handle: impl KeyspaceReadHandle) {
        assert_eq!(handle.scan_group_version(cursor(2, 0)), Some(12));
        let value = handle.get(9, b"k").await.unwrap().unwrap();
        assert_eq!(value.as_ref(), b"\x00\x09k");
        let values = handle.multi_get(9, &[b"a", b"b"]).await.unwrap();
        let values: Vec<_> = values.iter().map(Option::as_deref).collect();
        assert_eq!(
            values,
            [Some(&b"\x00\x09\x00\x02a"[..]), Some(b"\x00\x09\x00\x02b"),]
        );
        assert!(handle.exists(9, b"yes").await.unwrap());
        assert!(!handle.exists(9, b"no").await.unwrap());
        assert!(!handle.exists(8, b"yes").await.unwrap());
        let scan = handle.scan_positioned(cursor(3, 4), 5).await.unwrap();
        assert_eq!((scan.keys.len(), scan.next), (5, Some(cursor(3, 4))));
    }
    let handle = || EchoHandle {
        group_version: Some(10),
        fail: false,
    };
    block_on(check(Rc::new(handle())));
    block_on(check(Arc::new(handle())));
}

#[test]
fn a_handle_without_group_versions_reports_none() {
    let handle = FakeHandle {
        values: HashMap::new(),
    };
    assert_eq!(handle.scan_group_version(cursor(0, 0)), None);
}

#[test]
fn an_unknown_keyspace_is_a_miss_not_an_error() {
    let view = view(vec![("known", Some(ECHO), scan_state(1, 1))]);
    block_on(async {
        assert_eq!(view.get("nope", 9, b"yes").await.unwrap(), None);
        let values = view.multi_get("nope", 9, &[b"a", b"b"], 8).await.unwrap();
        assert_eq!(values, [None, None]);
        assert_eq!(view.exists("nope", 9, &[b"yes"], 8).await.unwrap(), 0);
        assert!(view.scan("nope").is_none());
    });
}

#[test]
fn batches_are_split_at_the_limit_and_a_zero_limit_still_progresses() {
    let view = view(vec![("ks", Some(ECHO), scan_state(1, 1))]);
    let batch_sizes = |limit| {
        let keys: [&[u8]; 3] = [b"a", b"b", b"c"];
        let values = block_on(view.multi_get("ks", 9, &keys, limit)).unwrap();
        for (value, key) in values.iter().zip(keys) {
            assert_eq!(&value.as_ref().unwrap()[4..], key);
        }
        values
            .iter()
            .map(|value| value.as_ref().unwrap()[3])
            .collect::<Vec<_>>()
    };
    assert_eq!(batch_sizes(2), [2, 2, 1]);
    assert_eq!(batch_sizes(3), [3, 3, 3]);
    assert_eq!(batch_sizes(0), [1, 1, 1]);

    // The last batch counts, too.
    let keys: [&[u8]; 3] = [b"yes1", b"no", b"yes2"];
    for limit in [0, 1, 2, 3] {
        let found = block_on(view.exists("ks", 9, &keys, limit)).unwrap();
        assert_eq!(found, 2, "limit {limit}");
    }
}

#[test]
fn a_failed_read_reports_the_engine_error_from_every_method() {
    let broken = EchoHandle {
        group_version: None,
        fail: true,
    };
    let view = view(vec![("ks", Some(broken), scan_state(1, 1))]);
    let shown = |error: AccessError| error.to_string();
    block_on(async {
        let expected = EngineError::Engine("disk gone".into()).to_string();
        assert!(expected.contains("disk gone"));
        let error = view.get("ks", 9, b"k").await.map_err(shown);
        assert_eq!(error, Err(expected.clone()));
        let error = view.multi_get("ks", 9, &[b"k"], 8).await.map_err(shown);
        assert_eq!(error, Err(expected.clone()));
        let error = view.exists("ks", 9, &[b"k"], 8).await.map_err(shown);
        assert_eq!(error, Err(expected.clone()));
        let scanner = view.scan("ks").unwrap();
        let result = scanner.scan_positioned(cursor(0, 0), 1).await;
        assert_eq!(result.err().map(shown), Some(expected));
    });
}

#[test]
fn scan_entries_are_ordered_by_keyspace_identifier() {
    // Names, insertion order and snapshot identifiers all disagree with the
    // identifier order.
    let view = view(vec![
        ("b", Some(ECHO), scan_state(300, 1)),
        ("c", None, scan_state(2, 9)),
        ("a", Some(ECHO), scan_state(17, 5)),
    ]);
    let entries: Vec<_> = view
        .scan_entries_by_id()
        .into_iter()
        .map(|(id, name, state)| (id.as_u16(), name, state))
        .collect();
    assert_eq!(
        entries,
        [
            (2, "c".to_string(), scan_state(2, 9)),
            (17, "a".to_string(), scan_state(17, 5)),
            (300, "b".to_string(), scan_state(300, 1)),
        ]
    );
}

#[test]
fn scan_version_is_the_low_five_bits_of_the_snapshot() {
    for (snapshot, version) in [(0, 0), (1, 1), (31, 31), (32, 0), (0xff_ffe5, 5)] {
        assert_eq!(scan_state(1, snapshot).scan_version(), version);
    }
    let published = PublishedKeyspaceSnapshot {
        keyspace_identifier: KeyspaceIdentifier::new(4),
        snapshot_identifier: SnapshotIdentifier::new(6),
        engine_snapshot: (),
    };
    assert_eq!(
        KeyspaceScanState::from_published_snapshot(&published),
        scan_state(4, 6)
    );
    assert_eq!(
        KeyspaceScanState::for_unloaded_keyspace(KeyspaceIdentifier::new(4)),
        scan_state(4, 0)
    );
}

#[test]
fn a_stale_cursor_restarts_the_keyspace_or_only_its_group() {
    let progressive = EchoHandle {
        group_version: Some(10),
        fail: false,
    };
    let view = view(vec![
        ("atomic", Some(ECHO), scan_state(1, 33)),
        ("progressive", Some(progressive), scan_state(2, 33)),
        ("unloaded", None, scan_state(3, 33)),
    ]);
    let at = cursor(3, 77);

    for name in ["atomic", "unloaded"] {
        let scanner = view.scan(name).unwrap();
        assert_eq!(scanner.scan_state().snapshot_identifier.as_u64(), 33);
        assert_eq!(scanner.cursor_version(at), 1, "{name}");
        assert_eq!(scanner.resume_cursor(at, 1), at, "{name}");
        let restarted = scanner.resume_cursor(at, 2);
        assert_eq!(restarted, KeyspaceScanCursor::START, "{name}");
    }

    let scanner = view.scan("progressive").unwrap();
    // Group 3's own generation, not the snapshot's version.
    assert_eq!(scanner.cursor_version(at), 13);
    assert_eq!(scanner.resume_cursor(at, 13), at);
    assert_eq!(scanner.resume_cursor(at, 1), cursor(3, 0));
}

#[test]
fn the_default_scanner_restarts_a_stale_cursor() {
    struct Scanner;
    impl KeyspaceScanner for Scanner {
        fn scan_state(&self) -> KeyspaceScanState {
            scan_state(1, 34)
        }
        async fn scan_positioned(
            &self,
            _cursor: KeyspaceScanCursor,
            _limit: usize,
        ) -> Result<PositionedKeyspaceScanResult, AccessError> {
            unreachable!("this test never scans")
        }
    }
    let at = cursor(3, 77);
    assert_eq!(Scanner.cursor_version(at), 2);
    assert_eq!(Scanner.resume_cursor(at, 2), at);
    assert_eq!(Scanner.resume_cursor(at, 3), KeyspaceScanCursor::START);
}

#[test]
fn scanning_an_unloaded_keyspace_ends_at_once() {
    let view = view(vec![
        ("loaded", Some(ECHO), scan_state(1, 1)),
        ("unloaded", None, scan_state(2, 0)),
    ]);
    block_on(async {
        let scanner = view.scan("unloaded").unwrap();
        let result = scanner.scan_positioned(cursor(0, 7), 4).await.unwrap();
        assert!(result.keys.is_empty());
        assert_eq!(result.next, None);

        let scanner = view.scan("loaded").unwrap();
        let result = scanner.scan_positioned(cursor(0, 7), 4).await.unwrap();
        assert_eq!((result.keys.len(), result.next), (4, Some(cursor(0, 7))));
    });
}

#[test]
fn spsc_channel_returns_undelivered_values() {
    let (tx, mut rx) = spsc_channel(1);
    block_on(tx.send(1)).unwrap();
    let full = tx.try_send(2).unwrap_err();
    assert_eq!(format!("{full:?}"), "SpscTrySendError::Full(..)");
    assert!(matches!(full, SpscTrySendError::Full(2)));
    assert_eq!(block_on(rx.recv()), Some(1));

    drop(rx);
    let gone = tx.try_send(3).unwrap_err();
    assert_eq!(format!("{gone:?}"), "SpscTrySendError::Disconnected(..)");
    assert!(matches!(gone, SpscTrySendError::Disconnected(3)));
    let SpscSendError::Disconnected(value) = block_on(tx.send(4)).unwrap_err();
    assert_eq!(value, 4);
    let gone = SpscSendError::Disconnected(4);
    assert_eq!(format!("{gone:?}"), "SpscSendError::Disconnected(..)");

    let (tx, mut rx) = spsc_channel::<u8>(1);
    drop(tx);
    assert_eq!(block_on(rx.recv()), None);
    let (ack, acked) = ack_channel();
    ack.send(5).unwrap();
    assert_eq!(block_on(acked), Ok(5));
}

// ---------------------------------------------------------------------------
// EngineKeyspaceAccessCell over real SSTs
// ---------------------------------------------------------------------------

/// An engine snapshot of one slot group holding `key` = `value`, and its file.
async fn engine_snapshot(
    dir: &std::path::Path,
    value: &str,
) -> (KeyspaceEngineSnapshot, std::path::PathBuf) {
    let path = dir.join(format!("{value}.sst"));
    let entries = vec![(b"key".to_vec(), value.as_bytes().to_vec())];
    brr_testutil::sst::create_sst_file(&path, entries).unwrap();
    let options = SnapshotOpenOptions {
        direct_io: false,
        verify_checksums: true,
        enable_mmap: false,
        use_bloom_filters: true,
        bloom_filters_first: false,
        size_limits: brr_sstdb::EntrySizeLimits::default(),
    };
    let groups = vec![Some(SlotGroupPaths {
        base_paths: vec![path.clone()],
    })];
    let snapshot = KeyspaceEngineSnapshot::open_sstdb_grouped("ks".into(), 1, groups, &options)
        .await
        .unwrap();
    (snapshot, path)
}

fn update_of(
    entries: Vec<(&str, u64, Option<KeyspaceEngineSnapshot>)>,
) -> KeyspaceAccessUpdate<KeyspaceEngineSnapshot> {
    let entry = |(name, snapshot, engine): (&str, u64, Option<KeyspaceEngineSnapshot>)| {
        (
            name.to_string(),
            KeyspaceAccessUpdateEntry {
                keyspace_identifier: KeyspaceIdentifier::new(7),
                snapshot_identifier: engine
                    .is_some()
                    .then_some(SnapshotIdentifier::new(snapshot)),
                engine_snapshot: engine,
                query_activity: QueryActivityTracker::new(Arc::new(AtomicBool::new(false))),
            },
        )
    };
    KeyspaceAccessUpdate {
        keyspaces: entries.into_iter().map(entry).collect(),
    }
}

async fn read(cell: &EngineKeyspaceAccessCell, keyspace: &str) -> Option<Bytes> {
    cell.current().get(keyspace, 0, b"key").await.unwrap()
}

fn state_of(cell: &EngineKeyspaceAccessCell, keyspace: &str) -> KeyspaceScanState {
    cell.current().scan(keyspace).unwrap().scan_state()
}

#[test]
#[cfg_attr(miri, ignore = "io_uring and RocksDB fixtures")]
fn a_failed_refresh_keeps_serving_what_the_worker_had() {
    let dir = tempfile::tempdir().unwrap();
    brr_testutil::uring::start(async {
        let (v1, _) = engine_snapshot(dir.path(), "v1").await;
        let (v2, v2_path) = engine_snapshot(dir.path(), "v2").await;
        let (v3, _) = engine_snapshot(dir.path(), "v3").await;
        let first = update_of(vec![("ks", 1, Some(v1)), ("empty", 0, None)]);
        let cell = EngineKeyspaceAccessCell::open(3, first, 4).await.unwrap();
        assert_eq!(read(&cell, "ks").await.as_deref(), Some(&b"v1"[..]));
        assert_eq!(read(&cell, "empty").await, None);
        assert_eq!(state_of(&cell, "ks"), scan_state(7, 1));
        assert_eq!(state_of(&cell, "empty"), scan_state(7, 0));

        // v2's file is gone by the time this worker opens it.
        std::fs::remove_file(v2_path).unwrap();
        let broken = || {
            update_of(vec![
                ("ks", 2, Some(v2.clone())),
                ("new", 2, Some(v2.clone())),
            ])
        };
        cell.refresh(broken()).await.unwrap_err();
        assert_eq!(read(&cell, "ks").await.as_deref(), Some(&b"v1"[..]));
        assert_eq!(state_of(&cell, "ks"), scan_state(7, 1));
        // A keyspace this worker never served is listed, but reads miss.
        assert_eq!(read(&cell, "new").await, None);
        assert_eq!(state_of(&cell, "new"), scan_state(7, 0));

        cell.refresh(update_of(vec![("ks", 3, Some(v3))]))
            .await
            .unwrap();
        assert_eq!(read(&cell, "ks").await.as_deref(), Some(&b"v3"[..]));
        assert_eq!(state_of(&cell, "ks"), scan_state(7, 3));
    });
}

/// A failed version is not recorded as open, whether the worker already served
/// the keyspace or not. A refresh reports only its first error, so each case
/// needs a worker of its own.
#[test]
#[cfg_attr(miri, ignore = "io_uring and RocksDB fixtures")]
fn a_failed_refresh_is_tried_again() {
    let dir = tempfile::tempdir().unwrap();
    brr_testutil::uring::start(async {
        let (v1, _) = engine_snapshot(dir.path(), "v1").await;
        let (v2, v2_path) = engine_snapshot(dir.path(), "v2").await;
        let v2_moved = v2_path.with_extension("moved");
        for name in ["ks", "new"] {
            let first = update_of(vec![("ks", 1, Some(v1.clone()))]);
            let cell = EngineKeyspaceAccessCell::open(0, first, 4).await.unwrap();
            let second = || update_of(vec![(name, 2, Some(v2.clone()))]);
            std::fs::rename(&v2_path, &v2_moved).unwrap();
            cell.refresh(second()).await.unwrap_err();
            cell.refresh(second()).await.unwrap_err();
            // The same snapshot is served once its file can be opened.
            std::fs::rename(&v2_moved, &v2_path).unwrap();
            cell.refresh(second()).await.unwrap();
            assert_eq!(read(&cell, name).await.as_deref(), Some(&b"v2"[..]));
            assert_eq!(state_of(&cell, name), scan_state(7, 2));
        }
    });
}

#[test]
#[cfg_attr(miri, ignore = "io_uring and RocksDB fixtures")]
fn an_unchanged_refresh_replaces_only_the_activity_tracker() {
    let dir = tempfile::tempdir().unwrap();
    brr_testutil::uring::start(async {
        let (v1, v1_path) = engine_snapshot(dir.path(), "v1").await;
        let update = || update_of(vec![("ks", 1, Some(v1.clone()))]);
        let cell = EngineKeyspaceAccessCell::open(0, update(), 4)
            .await
            .unwrap();
        let mut unchanged = update();
        let queried = Arc::new(AtomicBool::new(false));
        unchanged.keyspaces.get_mut("ks").unwrap().query_activity =
            QueryActivityTracker::new(Arc::clone(&queried));
        cell.refresh(unchanged).await.unwrap();
        assert!(!queried.load(Ordering::Relaxed));
        assert!(read(&cell, "ks").await.is_some());
        assert!(queried.load(Ordering::Relaxed));
        // Scans in progress go on.
        assert_eq!(state_of(&cell, "ks"), scan_state(7, 1));

        // The next refresh still knows that nothing changed: opening the
        // handle again would fail without the file.
        std::fs::remove_file(v1_path).unwrap();
        cell.refresh(update()).await.unwrap();
        assert_eq!(read(&cell, "ks").await.as_deref(), Some(&b"v1"[..]));
    });
}

#[test]
#[cfg_attr(miri, ignore = "io_uring and RocksDB fixtures")]
fn a_refresh_uses_a_prepared_handle_until_it_is_released() {
    let dir = tempfile::tempdir().unwrap();
    brr_testutil::uring::start(async {
        let (mut v1, _) = engine_snapshot(dir.path(), "v1").await;
        let (mut v2, v2_path) = engine_snapshot(dir.path(), "v2").await;
        // Prepared handles serve progressive publications only.
        for snapshot in [&mut v1, &mut v2] {
            let files = crate::manifest::VersionedFileSet::single_group("v".into(), vec![]);
            snapshot.enable_progressive_scan(&files).unwrap();
        }
        let mut cells = Vec::new();
        for worker in 0..2 {
            let first = update_of(vec![("ks", 1, Some(v1.clone()))]);
            let cell = EngineKeyspaceAccessCell::open(worker, first, 4)
                .await
                .unwrap();
            cell.prepare_activation("ks".into(), v2.clone())
                .await
                .unwrap();
            assert_eq!(read(&cell, "ks").await.as_deref(), Some(&b"v1"[..]));
            cells.push(cell);
        }
        cells[1].release_prepared("ks");

        // Without its file, v2 can be served only by a handle already open.
        std::fs::remove_file(v2_path).unwrap();
        let second = || update_of(vec![("ks", 2, Some(v2.clone()))]);
        cells[0].refresh(second()).await.unwrap();
        assert_eq!(read(&cells[0], "ks").await.as_deref(), Some(&b"v2"[..]));
        cells[1].refresh(second()).await.unwrap_err();
        assert_eq!(read(&cells[1], "ks").await.as_deref(), Some(&b"v1"[..]));
    });
}

#[test]
#[cfg_attr(miri, ignore = "io_uring and RocksDB fixtures")]
fn a_worker_that_cannot_open_its_first_handles_fails_to_start() {
    let dir = tempfile::tempdir().unwrap();
    brr_testutil::uring::start(async {
        let (snapshot, path) = engine_snapshot(dir.path(), "v1").await;
        std::fs::remove_file(path).unwrap();
        let update = update_of(vec![("ks", 1, Some(snapshot))]);
        let error = EngineKeyspaceAccessCell::open(0, update, 4).await.err();
        assert!(matches!(error, Some(EngineError::Io(_))), "{error:?}");
    });
}

/// The batch, existence and scan calls of a view reach a real engine.
#[test]
#[cfg_attr(miri, ignore = "io_uring and RocksDB fixtures")]
fn a_view_over_a_real_engine_serves_every_call() {
    async fn check(access: &impl KeyspaceAccess) {
        let keys = [&b"key"[..], b"missing"];
        let values = access.multi_get("ks", 0, &keys, 10).await.unwrap();
        assert_eq!(values, [Some(Bytes::from_static(b"v1")), None]);
        let found = access.exists("ks", 0, &keys, 10).await.unwrap();
        assert_eq!(found, 1);
        let scanner = access.scan("ks").unwrap();
        assert_eq!(scanner.scan_state(), scan_state(7, 1));
        let start = KeyspaceScanCursor::START;
        let page = scanner.scan_positioned(start, 10).await.unwrap();
        assert_eq!(page.keys, [b"key"]);
        assert!(access.scan("unknown").is_none());
    }
    let group_version = |snapshot: KeyspaceEngineSnapshot| async move {
        let handle = Rc::new(snapshot.open_handle().await.unwrap());
        KeyspaceReadHandle::scan_group_version(&handle, KeyspaceScanCursor::START)
    };
    let dir = tempfile::tempdir().unwrap();
    brr_testutil::uring::start(async {
        let (v1, _) = engine_snapshot(dir.path(), "v1").await;
        let mut progressive = v1.clone();
        let files = crate::manifest::VersionedFileSet::single_group("v1".into(), vec![]);
        progressive.enable_progressive_scan(&files).unwrap();
        assert_eq!(group_version(v1.clone()).await, None);
        assert_eq!(group_version(progressive).await, Some(1));

        let update = update_of(vec![("ks", 1, Some(v1))]);
        let cell = EngineKeyspaceAccessCell::open(0, update, 4).await.unwrap();
        check(&*cell.current()).await;
    });
}
