//! Per-worker metric aggregator: each worker thread accumulates hot metrics into
//! a plain, non-atomic thread-local, then merges them into a shared atomic
//! accumulator on its own thread; the flush task publishes the shared totals.
//!
//! Recording through the `metrics` facade costs a dispatch + a thread-local
//! lookup + an atomic per record. Accumulating into a per-thread struct instead
//! makes the hot path a plain `+=` and moves the atomics from once-per-record to
//! once-per-flush.
//!
//! The local is non-atomic, so it must only ever be touched by its owning thread
//! — both the hot-path writes and the periodic merge. That needs a runtime with
//! no task migration (compio's thread-per-core; not work-stealing Tokio). A
//! `RefCell` makes that safe: a reentrant `with`/`merge` panics rather than
//! aliasing `&mut`.

use std::cell::{Cell, RefCell};
use std::thread::LocalKey;

thread_local! {
    /// Set by [`install`] on each merge-registered worker. The merge path
    /// `debug_assert!`s it, so a drain wired onto a non-worker thread trips in
    /// tests. Compiled out in release.
    static INSTALLED: Cell<bool> = const { Cell::new(false) };
}

/// A set of hot metrics accumulated per-thread and merged into shared state.
///
/// Implementors supply the thread-local storage ([`local`](Self::local)) and the
/// process-global shared accumulator ([`shared`](Self::shared)). The hot path
/// records through [`with`](Self::with); [`merge_into`](Self::merge_into) drains
/// the local into the shared accumulator; [`emit`](Self::emit) publishes the
/// shared totals at flush. There is no handle type — the entry points are
/// `Self`-static and monomorphised, so no `dyn` dispatch on the hot path.
pub(crate) trait WorkerAggregator: Sized + 'static {
    /// Cross-thread accumulator the merge drains into and the flush reads.
    type Shared: Default + Send + Sync + 'static;

    /// Empty accumulator; `const` so the thread-local is const-initialised.
    const EMPTY: Self;

    /// This thread's accumulator. Back it with a const-init
    /// `thread_local! { static L: RefCell<Self> }` and return `&L`.
    fn local() -> &'static LocalKey<RefCell<Self>>;

    /// The process-global shared accumulator (back it with a `OnceLock`).
    fn shared() -> &'static Self::Shared;

    /// Drain this thread's deltas into `shared` (additive) and reset the local.
    fn merge_into(&mut self, shared: &Self::Shared);

    /// Publish the shared totals through the `metrics` facade (the implementor's
    /// hook; runs once per flush via [`publish`](Self::publish)).
    fn emit(shared: &Self::Shared);

    /// Record into this thread's accumulator with a plain, non-atomic mutation.
    /// The closure is synchronous, so the borrow can't be held across an `.await`;
    /// reentering `with`/`merge` for the same type panics (`RefCell`).
    #[inline]
    fn with<R>(f: impl FnOnce(&mut Self) -> R) -> R {
        Self::local().with(|cell| f(&mut cell.borrow_mut()))
    }

    /// Merge this thread's local into the shared accumulator. Runs on the owning
    /// worker thread, periodically.
    fn merge_current_thread() {
        debug_assert!(
            INSTALLED.get(),
            "merge_current_thread called on a thread that never called install()"
        );
        let shared = Self::shared();
        Self::local().with(|cell| cell.borrow_mut().merge_into(shared));
    }

    /// Publish the shared totals through the facade (drives [`emit`](Self::emit)).
    fn publish() {
        Self::emit(Self::shared());
    }
}

/// Mark the current thread a merge-registered worker. Call once per data-plane
/// worker at startup, alongside its periodic
/// [`merge_current_thread`](WorkerAggregator::merge_current_thread).
pub(crate) fn install() {
    INSTALLED.with(|c| c.set(true));
}

#[cfg(test)]
mod tests;
