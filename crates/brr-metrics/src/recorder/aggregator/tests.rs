use super::*;
use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::thread::LocalKey;

#[derive(Default)]
struct Shared {
    gets: AtomicU64,
    bytes: AtomicU64,
}

/// Declare a distinct aggregator type (its own thread-local + shared
/// accumulator) so tests don't share global state.
macro_rules! decl_set {
    ($name:ident) => {
        struct $name {
            gets: u64,
            bytes: u64,
        }
        impl WorkerAggregator for $name {
            type Shared = Shared;
            const EMPTY: Self = $name { gets: 0, bytes: 0 };

            fn local() -> &'static LocalKey<RefCell<Self>> {
                thread_local! {
                    static L: RefCell<$name> = const { RefCell::new($name::EMPTY) };
                }
                &L
            }
            fn shared() -> &'static Self::Shared {
                static S: OnceLock<Shared> = OnceLock::new();
                S.get_or_init(Shared::default)
            }
            fn merge_into(&mut self, shared: &Self::Shared) {
                shared.gets.fetch_add(self.gets, Ordering::Relaxed);
                shared.bytes.fetch_add(self.bytes, Ordering::Relaxed);
                self.gets = 0;
                self.bytes = 0;
            }
            fn emit(_shared: &Self::Shared) {}
        }
    };
}

decl_set!(SetMerge);
decl_set!(SetGuard);
decl_set!(SetThreads);

#[test]
fn record_then_merge_accumulates_and_resets_local() {
    install();

    SetMerge::with(|s| {
        s.gets += 1;
        s.bytes += 100;
    });
    SetMerge::with(|s| {
        s.gets += 1;
        s.bytes += 50;
    });

    // Nothing visible in shared until a merge.
    assert_eq!(SetMerge::shared().gets.load(Ordering::Relaxed), 0);

    SetMerge::merge_current_thread();
    assert_eq!(SetMerge::shared().gets.load(Ordering::Relaxed), 2);
    assert_eq!(SetMerge::shared().bytes.load(Ordering::Relaxed), 150);

    // The local resets on merge, so a second merge adds nothing.
    SetMerge::merge_current_thread();
    assert_eq!(SetMerge::shared().gets.load(Ordering::Relaxed), 2);

    // New records accumulate from zero again.
    SetMerge::with(|s| s.gets += 5);
    SetMerge::merge_current_thread();
    assert_eq!(SetMerge::shared().gets.load(Ordering::Relaxed), 7);
}

#[test]
fn per_thread_isolation_then_additive_merge() {
    const THREADS: u64 = 8;
    const PER_THREAD: u64 = 1000;

    std::thread::scope(|sc| {
        for _ in 0..THREADS {
            sc.spawn(|| {
                install();
                for _ in 0..PER_THREAD {
                    SetThreads::with(|s| {
                        s.gets += 1;
                        s.bytes += 10;
                    });
                }
                SetThreads::merge_current_thread();
            });
        }
    });

    assert_eq!(
        SetThreads::shared().gets.load(Ordering::Relaxed),
        THREADS * PER_THREAD
    );
    assert_eq!(
        SetThreads::shared().bytes.load(Ordering::Relaxed),
        THREADS * PER_THREAD * 10
    );
}

/// `emit` mirrors the shared total into a sink so the test can observe `publish`.
static PUBLISHED_GETS: AtomicU64 = AtomicU64::new(0);
struct SetPublish {
    gets: u64,
}
impl WorkerAggregator for SetPublish {
    type Shared = Shared;
    const EMPTY: Self = SetPublish { gets: 0 };
    fn local() -> &'static LocalKey<RefCell<Self>> {
        thread_local! {
            static L: RefCell<SetPublish> = const { RefCell::new(SetPublish::EMPTY) };
        }
        &L
    }
    fn shared() -> &'static Self::Shared {
        static S: OnceLock<Shared> = OnceLock::new();
        S.get_or_init(Shared::default)
    }
    fn merge_into(&mut self, shared: &Self::Shared) {
        shared.gets.fetch_add(self.gets, Ordering::Relaxed);
        self.gets = 0;
    }
    fn emit(shared: &Self::Shared) {
        PUBLISHED_GETS.store(shared.gets.load(Ordering::Relaxed), Ordering::Relaxed);
    }
}

#[test]
fn publish_emits_shared_totals() {
    install();
    SetPublish::with(|s| s.gets += 7);
    SetPublish::merge_current_thread();
    SetPublish::publish();
    assert_eq!(PUBLISHED_GETS.load(Ordering::Relaxed), 7);
}

/// The `install` debug-assert fires when a thread merges without registering.
#[cfg(debug_assertions)]
#[test]
fn merge_without_install_panics() {
    let result = std::thread::spawn(|| {
        SetGuard::merge_current_thread();
    })
    .join();
    assert!(result.is_err());
}

decl_set!(SetReentry);

/// Reentrant access to the same set would alias `&mut Self`; the `RefCell` borrow
/// catches it (in release too).
#[test]
#[should_panic(expected = "already borrowed")]
fn reentrant_with_same_set_panics() {
    install();
    SetReentry::with(|_outer| {
        SetReentry::with(|_inner| {});
    });
}
