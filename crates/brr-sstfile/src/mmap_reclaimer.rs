//! Serial, off-thread destruction of worker-private SST mappings.

use std::io;
use std::sync::{mpsc, Arc, Mutex, Weak};
use std::time::Instant;

use memmap2::Mmap;
use tokio::sync::oneshot;

/// A serial reclaimer shared by the control plane's live SST stores.
///
/// Create this on a control-plane thread before opening worker readers. The
/// reclaimer inherits that thread's CPU affinity and scheduling priority. It
/// needs no async runtime, and never joins or waits for queue capacity on a
/// worker. The snapshot retirement protocol must await [`Self::drain`] before
/// GC or another activation; that bounds pending work by the retiring handles,
/// rather than putting blocking backpressure in a reader's destructor.
#[derive(Clone)]
pub struct MmapReclaimer(Arc<Inner>);

struct Inner {
    sender: mpsc::Sender<Work>,
}

struct Work {
    mapping: Option<Retired>,
    done: Option<oneshot::Sender<()>>,
    // Keep the shared instance discoverable while work is queued. Otherwise a
    // new store could start a second reclaimer while the old one still unmaps.
    keep_alive: MmapReclaimer,
}

/// A mapping handed off by a worker, with the context needed to report how
/// long it waited in the queue and how long the unmap itself took.
struct Retired {
    mapping: Mmap,
    file_id: u64,
    queued_at: Instant,
}

impl MmapReclaimer {
    /// Reuse the process's live reclaimer, or start one on the control plane.
    ///
    /// The weak registry does not keep a thread alive after all stores, readers,
    /// and queued work are gone. Thread creation failure fails snapshot opening
    /// instead of silently reverting to worker-local unmapping.
    pub fn shared() -> io::Result<Self> {
        static SHARED: Mutex<Weak<Inner>> = Mutex::new(Weak::new());
        let mut shared = SHARED
            .lock()
            .map_err(|_| io::Error::other("mmap reclaimer registry poisoned"))?;
        if let Some(inner) = shared.upgrade() {
            return Ok(Self(inner));
        }
        let reclaimer = Self::start()?;
        *shared = Arc::downgrade(&reclaimer.0);
        Ok(reclaimer)
    }

    fn start() -> io::Result<Self> {
        let (sender, receiver) = mpsc::channel();
        std::thread::Builder::new()
            .name("brr-mmap-reclaim".into())
            .spawn(move || reclaim(receiver))?;
        Ok(Self(Arc::new(Inner { sender })))
    }

    pub(crate) fn retire(&self, mapping: Mmap, file_id: u64) {
        let work = Work {
            mapping: Some(Retired {
                mapping,
                file_id,
                queued_at: Instant::now(),
            }),
            done: None,
            keep_alive: self.clone(),
        };
        if let Err(error) = self.0.sender.send(work) {
            // Only possible if the reclaimer died unexpectedly. Do not turn a
            // background failure into a worker stall. Retain the address range
            // until process exit; drain() fails, so refresh fails closed and
            // the coordinator skips GC and halts further reconciliation.
            tracing::error!(
                file_id,
                "mmap reclaimer stopped; retaining mapping until process exit"
            );
            std::mem::forget(error.0.mapping);
        }
    }

    /// Wait for all mappings submitted before this call to be unmapped.
    ///
    /// This is a runtime-neutral future: compio workers can await it without
    /// entering Tokio. Call only after the relevant old readers have drained;
    /// a fence cannot account for a reader that still owns its mapping.
    pub async fn drain(&self) -> io::Result<()> {
        let (done, completed) = oneshot::channel();
        self.0
            .sender
            .send(Work {
                mapping: None,
                done: Some(done),
                keep_alive: self.clone(),
            })
            .map_err(|_| io::Error::other("mmap reclaimer stopped before retirement"))?;
        completed
            .await
            .map_err(|_| io::Error::other("mmap reclaimer stopped during retirement"))
    }
}

fn reclaim(receiver: mpsc::Receiver<Work>) {
    for work in receiver {
        let Work {
            mapping,
            done,
            keep_alive,
        } = work;
        if let Some(retired) = mapping {
            unmap(retired);
        }
        if let Some(done) = done {
            // A cancelled refresh does not cancel reclamation.
            let _ = done.send(());
        }
        drop(keep_alive);
    }
}

fn unmap(retired: Retired) {
    let Retired {
        mapping,
        file_id,
        queued_at,
    } = retired;
    let bytes = mapping.len();
    let queued = queued_at.elapsed();
    let started = Instant::now();
    drop(mapping);
    let unmap = started.elapsed();
    tracing::info!(
        file_id,
        bytes,
        queued_us = queued.as_micros(),
        unmap_us = unmap.as_micros(),
        "unmapped retired SST mapping"
    );
}

#[cfg(all(test, not(miri)))]
mod tests;
