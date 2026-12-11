//! Least-connections placement of accepted connections across data-plane threads.
//!
//! Each data-plane thread owns a `SO_REUSEPORT` listener, so the kernel picks
//! the accepting thread by hashing the connection 4-tuple. That is the only
//! placement decision the kernel ever makes: connections are long-lived and
//! never rebalanced, so hash noise (about ±8% per thread at a few hundred
//! connections, worst thread 15–25% over the mean) persists until clients
//! reconnect, and the hot thread's connections pay proportionally more
//! head-of-line delay behind their neighbours' batches.
//!
//! The balancer corrects placement at accept time. Every thread's live
//! connection count lives in a shared array; the accepting thread picks the
//! least-loaded thread (ties keep the connection local) and, when that is a
//! different thread, hands the socket over a per-thread channel. The target
//! adopts the socket on its own runtime. Connections are long-lived, so the
//! one-time handoff cost is irrelevant. Target selection and reservation are
//! coupled with a compare-exchange: if another acceptor changed the chosen
//! count, selection is retried instead of letting concurrent acceptors stampede
//! the same stale minimum. Starting from a balanced state, concurrent arrivals
//! therefore keep counts within one while there are no intervening departures.
//!
//! Accounting moves with the socket: the pod-wide slot and the per-thread slot
//! travel inside the [`Handoff`] message and release on drop, so a message the
//! target never adopts (it exited, or the phase stopped accepting) frees both
//! counts without any extra bookkeeping.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tokio::sync::mpsc;

use super::ActiveConnectionGuard;

/// A connection accepted on one data-plane thread, in transit to another.
pub(super) struct Handoff {
    /// The connection, detached from the accepting thread's runtime. A dup of
    /// the accepted descriptor: the accepting thread closes its own copy.
    pub stream: std::net::TcpStream,
    pub peer_addr: SocketAddr,
    /// Pod-wide active-connection slot, claimed by the acceptor at the limit
    /// check. Released when the connection task ends — or when this message is
    /// dropped unadopted.
    pub pod_slot: ActiveConnectionGuard,
    /// The target thread's per-thread slot, claimed by the acceptor when it
    /// chose the target. Same release semantics as `pod_slot`.
    pub thread_slot: ThreadSlot,
}

/// Shared placement state: one live-connection counter and one handoff sender
/// per data-plane thread.
pub(super) struct AcceptBalancer {
    counts: Arc<[AtomicUsize]>,
    senders: Vec<mpsc::UnboundedSender<Handoff>>,
    enabled: bool,
}

impl AcceptBalancer {
    /// Build the balancer over `counts` (one counter per thread, indexed by
    /// thread id) and create a handoff channel per thread. The returned
    /// receivers are indexed by thread id; each thread drives its own.
    ///
    /// With `enabled == false` every accepted connection stays on the thread
    /// that accepted it (the kernel's `SO_REUSEPORT` placement) and the
    /// channels are never used; the counters are still maintained so the
    /// per-thread distribution remains observable.
    pub fn new(
        counts: Arc<[AtomicUsize]>,
        enabled: bool,
    ) -> (Self, Vec<mpsc::UnboundedReceiver<Handoff>>) {
        let (senders, receivers): (Vec<_>, Vec<_>) =
            (0..counts.len()).map(|_| mpsc::unbounded_channel()).unzip();
        (
            Self {
                counts,
                senders,
                enabled,
            },
            receivers,
        )
    }

    /// Choose and reserve the thread that should own a connection just accepted
    /// on `accepting`.
    ///
    /// Selection and increment must be one optimistic operation. A separate
    /// "pick, then claim" lets every acceptor observe the same minimum before
    /// any of them publishes its reservation. The compare-exchange permits one
    /// reservation against an observed count; losers rescan the now-current
    /// distribution.
    pub fn claim_target(&self, accepting: usize) -> ThreadSlot {
        if !self.enabled {
            return self.claim(accepting);
        }

        loop {
            let (target, observed) = least_loaded(&self.counts, accepting);
            let next = observed
                .checked_add(1)
                .expect("per-thread connection count overflow");
            if self.counts[target]
                .compare_exchange(observed, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return ThreadSlot {
                    counts: Arc::clone(&self.counts),
                    thread: target,
                };
            }
        }
    }

    /// Claim a per-thread slot on `thread`. The count is incremented now, on
    /// the accepting thread, so concurrent acceptors see the pending
    /// connection before the target has adopted it.
    pub fn claim(&self, thread: usize) -> ThreadSlot {
        self.counts[thread].fetch_add(1, Ordering::SeqCst);
        ThreadSlot {
            counts: Arc::clone(&self.counts),
            thread,
        }
    }

    /// Hand a connection to `target`'s adoption loop. Fails with the message
    /// handed back if that thread's receiver is gone (the thread exited or is
    /// draining); the caller then adopts the connection itself.
    pub fn hand_off(&self, target: usize, handoff: Handoff) -> Result<(), Handoff> {
        self.senders[target].send(handoff).map_err(|e| e.0)
    }
}

/// Index and observed count of the least-loaded thread, with ties resolved
/// towards `accepting`.
///
/// Strict `<` against the accepting thread's own count is what keeps an
/// already-balanced placement in place: a connection moves only when some
/// other thread has strictly fewer live connections.
pub(super) fn least_loaded(counts: &[AtomicUsize], accepting: usize) -> (usize, usize) {
    let mut best = accepting;
    let mut best_count = counts[accepting].load(Ordering::SeqCst);
    for (thread, count) in counts.iter().enumerate() {
        let n = count.load(Ordering::SeqCst);
        if n < best_count {
            best = thread;
            best_count = n;
        }
    }
    (best, best_count)
}

/// RAII release of one thread's live-connection count.
///
/// Held by the connection task for its whole life (or by an in-flight
/// [`Handoff`] until adopted), so the per-thread counts stay exact through
/// clean close, error, handoff failure, and runtime teardown alike.
pub(super) struct ThreadSlot {
    counts: Arc<[AtomicUsize]>,
    thread: usize,
}

impl ThreadSlot {
    /// The thread this slot is charged to.
    pub fn thread(&self) -> usize {
        self.thread
    }
}

impl Drop for ThreadSlot {
    fn drop(&mut self) {
        self.counts[self.thread].fetch_sub(1, Ordering::SeqCst);
    }
}
