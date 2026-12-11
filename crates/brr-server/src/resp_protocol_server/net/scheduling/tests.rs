use std::cell::{Cell, RefCell};
use std::future::Future;
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::{pin, Pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use compio::runtime::RuntimeBuilder;

use super::{CommandBudget, SchedulingConfig, YieldNow};
use crate::config::ServerConfig;

fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn configuration_derives_from_server_config() {
    let default = SchedulingConfig::from_server_config(&ServerConfig::default());
    assert_eq!(default, SchedulingConfig::default());
    assert_eq!(default.commands_per_yield, None);
    assert_eq!(default.event_interval, None);
    assert!(!default.is_enabled());

    let enabled = SchedulingConfig::from_server_config(&ServerConfig {
        chunk_yield: true,
        chunk_yield_budget: NonZeroUsize::new(64).unwrap(),
        uring_event_interval: NonZeroU32::new(8),
        ..ServerConfig::default()
    });
    assert_eq!(enabled.commands_per_yield, Some(64));
    assert_eq!(enabled.event_interval, Some(8));
    assert!(enabled.is_enabled());

    // The budget is inert while yielding is off; the default budget is one
    // 16-command chunk once it is on.
    let budget_only = SchedulingConfig::from_server_config(&ServerConfig {
        chunk_yield_budget: NonZeroUsize::new(64).unwrap(),
        ..ServerConfig::default()
    });
    assert_eq!(budget_only.commands_per_yield, None);
    let yield_only = SchedulingConfig::from_server_config(&ServerConfig {
        chunk_yield: true,
        ..ServerConfig::default()
    });
    assert_eq!(yield_only.commands_per_yield, Some(16));
}

#[test]
fn completed_chunks_yield_before_more_work_and_keep_response_order() {
    let completed = Cell::new(0);
    let mut future = pin!(async {
        let mut budget = CommandBudget::new(Some(32));
        let mut responses = Vec::new();
        for i in 0..5 {
            let response = budget
                .run_chunk(16, async {
                    completed.set(completed.get() + 1);
                    i
                })
                .await;
            responses.push(response);
        }
        responses
    });
    assert!(poll_once(future.as_mut()).is_pending());
    assert_eq!(completed.get(), 2);
    assert!(poll_once(future.as_mut()).is_pending());
    assert_eq!(completed.get(), 4);
    // Finishing the final chunk does not insert a yield before flushing.
    assert_eq!(poll_once(future.as_mut()), Poll::Ready(vec![0, 1, 2, 3, 4]));
}

#[test]
fn disabled_budget_keeps_resident_batches_inline() {
    let mut future = pin!(async {
        let mut budget = CommandBudget::new(None);
        for _ in 0..100 {
            budget.run_chunk(16, std::future::ready(())).await;
        }
    });
    assert_eq!(poll_once(future.as_mut()), Poll::Ready(()));
}

#[test]
fn command_io_suspension_resets_the_budget() {
    let mut future = pin!(async {
        let mut budget = CommandBudget::new(Some(32));
        budget.run_chunk(16, std::future::ready(())).await;
        // Models a command waiting for a permit/read, then finishing on resume.
        budget.run_chunk(16, YieldNow::default()).await;
        budget.run_chunk(16, std::future::ready(())).await;
    });
    assert!(poll_once(future.as_mut()).is_pending());
    // The command's own suspension was enough; no extra fairness wait follows.
    assert_eq!(poll_once(future.as_mut()), Poll::Ready(()));
}

#[test]
fn intermediate_flush_suspension_resets_the_budget() {
    let mut future = pin!(async {
        let mut budget = CommandBudget::new(Some(32));
        budget.run_chunk(16, std::future::ready(())).await;
        budget.wait_for(YieldNow::default()).await;
        budget.run_chunk(16, std::future::ready(())).await;
        budget.run_chunk(16, std::future::ready(())).await;
    });
    assert!(poll_once(future.as_mut()).is_pending());
    assert_eq!(poll_once(future.as_mut()), Poll::Ready(()));
}

#[test]
fn runtime_interval_limits_self_waking_tasks_per_tick() {
    for interval in [1, 4, 8, 61] {
        let config = SchedulingConfig {
            commands_per_yield: Some(16),
            event_interval: Some(interval),
        };
        let mut builder = RuntimeBuilder::new();
        config.configure_runtime(&mut builder);
        let runtime = builder.build().unwrap();
        let order = Rc::new(RefCell::new(Vec::new()));
        let handles: Vec<_> = (0..2)
            .map(|id| {
                let order = Rc::clone(&order);
                runtime.spawn(async move {
                    let mut budget = CommandBudget::new(config.commands_per_yield);
                    for _ in 0..64 {
                        budget
                            .run_chunk(16, async { order.borrow_mut().push(id) })
                            .await;
                    }
                })
            })
            .collect();
        runtime.enter(|| {
            // Two hot tasks exercise compio's live ready queue: self-wakes can
            // be revisited in the same tick. The event interval must still
            // return control to the runtime loop after the configured budget.
            assert!(runtime.run());
            assert_eq!(order.borrow().len(), interval as usize);
            for (i, &id) in order.borrow().iter().enumerate() {
                assert_eq!(id, i % 2, "other ready connections must get a turn");
            }
        });
        runtime.block_on(async {
            for handle in handles {
                handle.await.unwrap();
            }
        });
        assert_eq!(order.borrow().len(), 128);
    }
}
