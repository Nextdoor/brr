//! Opt-in command fairness and executor/driver scheduling experiments.
//!
//! A self-waking yield only schedules runnable tasks. compio may poll it
//! again within the same executor tick, so I/O progress is separately governed
//! by the runtime's event interval. Keep driver polling in the runtime loop.

use std::future::{poll_fn, Future};
use std::pin::{pin, Pin};
use std::task::{Context, Poll};

use compio::runtime::RuntimeBuilder;

use crate::config::ServerConfig;

/// Data-plane scheduling settings, resolved once from `[server]` (with any
/// `BRR_CHUNK_YIELD*` / `BRR_URING_EVENT_INTERVAL` env override already
/// applied at startup) and carried on `ServerState` so every reactor thread
/// and connection sees the same values. The default is both experiments off.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SchedulingConfig {
    /// Commands executed since the task last suspended before it yields at
    /// the next chunk boundary; `None` disables chunk yielding.
    pub commands_per_yield: Option<usize>,
    /// compio executor event interval override; `None` keeps compio's default.
    pub event_interval: Option<u32>,
}

impl SchedulingConfig {
    pub fn from_server_config(server: &ServerConfig) -> Self {
        Self {
            commands_per_yield: server
                .chunk_yield
                .then_some(server.chunk_yield_budget.get()),
            event_interval: server.uring_event_interval.map(u32::from),
        }
    }

    /// True when either setting is explicitly set, whether or not the value
    /// happens to equal the runtime default.
    pub fn is_enabled(&self) -> bool {
        self.commands_per_yield.is_some() || self.event_interval.is_some()
    }

    pub(super) fn configure_runtime(&self, builder: &mut RuntimeBuilder) {
        if let Some(interval) = self.event_interval {
            // compio stores the interval as u32; the config type makes the
            // narrowing explicit rather than a silent usize truncation.
            builder.event_interval(interval as usize);
        }
    }
}

/// Count commands completed since the task last returned Pending. Check only
/// between chunks: this does not preempt a command, or bound a large MGET's
/// execution time. A final completed chunk can flush without an extra yield.
pub(super) struct CommandBudget {
    limit: Option<usize>,
    completed: usize,
}

impl CommandBudget {
    pub fn new(limit: Option<usize>) -> Self {
        Self {
            limit,
            completed: 0,
        }
    }

    pub async fn run_chunk<F: Future>(&mut self, commands: usize, future: F) -> F::Output {
        let Some(limit) = self.limit else {
            return future.await;
        };
        if self.completed >= limit {
            YieldNow::default().await;
            self.completed = 0;
        }
        let result = self.wait_for(future).await;
        self.completed += commands;
        result
    }

    /// Await command execution or an intermediate flush, forgetting earlier
    /// inline work if the operation actually gives control back to the runtime.
    pub async fn wait_for<F: Future>(&mut self, future: F) -> F::Output {
        if self.limit.is_none() {
            return future.await;
        }
        let mut future = pin!(future);
        poll_fn(|cx| {
            let result = future.as_mut().poll(cx);
            if result.is_pending() {
                self.completed = 0;
            }
            result
        })
        .await
    }
}

/// Return Pending once and join the end of the ready queue. This does not
/// force a driver poll; the runtime's event interval bounds polls per tick.
#[derive(Default)]
struct YieldNow {
    yielded: bool,
}

impl Future for YieldNow {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.yielded {
            Poll::Ready(())
        } else {
            self.yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

#[cfg(test)]
mod tests;
