//! Minimal compio runtime helpers for tests/benches that need a uring context.
//!
//! Wraps `compio::runtime::Runtime` construction in a single helper so the
//! migration didn't have to thread runtime-builder boilerplate through every
//! test. `compio::time::*` works inside the future without extra setup.
//!
//! `start_compio()` mirrors the production compio data-plane: no tokio runtime
//! is entered. `start()` is the compatibility helper for tests that still call
//! into helpers with tokio dependencies (e.g. `TokioBlockReader::open`,
//! `SstCache::spawn_background_core`).
//!
//! `spawn_catch_unwind()` wraps `compio::runtime::spawn` so a panic in the
//! spawned task surfaces as `Err(payload)` on the returned future instead of
//! vanishing silently. Pair with `resume_unwind_on_err()` to re-raise the panic
//! on the awaiting test thread so the assertion message is preserved.

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;

use compio::runtime::Runtime;
use futures::FutureExt;

/// Build a production-like compio io_uring runtime, run `fut` to completion,
/// and return its output.
pub fn start_compio<F: Future>(fut: F) -> F::Output {
    let rt = Runtime::new().expect("build compio runtime");
    rt.block_on(fut)
}

/// Build a compio runtime while entering a small tokio runtime for tests
/// that need `tokio::runtime::Handle::current()` or tokio filesystem/task
/// helpers from inside the future (e.g. `TokioBlockReader::open`, which
/// the coordinator open path runs under).
pub fn start<F: Future>(fut: F) -> F::Output {
    let tokio_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("build tokio runtime");
    let _tokio_guard = tokio_rt.enter();
    start_compio(fut)
}

/// Type returned by `spawn_catch_unwind`: `Ok(T)` on normal completion,
/// `Err(payload)` on panic.
pub type SpawnOutcome<T> = Result<T, Box<dyn Any + Send>>;

/// Spawn `fut` on the current compio runtime, returning a future whose output
/// is `Ok(T)` on completion and `Err(panic_payload)` on panic.
///
/// compio's `JoinHandle` (a) yields `Result<T, JoinError>` — an extra error
/// layer for cancel/panic — and (b) *cancels* the task when dropped. We wrap it
/// so callers see a flat [`SpawnOutcome`]: the spawned future catches its own
/// unwind (so the task never returns `JoinError::Panicked`), and the returned
/// future awaits the handle to completion (so it is never `Cancelled` unless
/// the caller drops it early, e.g. a test `timeout` elapsing).
pub fn spawn_catch_unwind<F>(fut: F) -> impl Future<Output = SpawnOutcome<F::Output>>
where
    F: Future + 'static,
    F::Output: 'static,
{
    let handle = compio::runtime::spawn(async move { AssertUnwindSafe(fut).catch_unwind().await });
    async move {
        handle
            .await
            .expect("spawned task was cancelled or panicked unexpectedly")
    }
}

/// Await a `SpawnOutcome` and re-raise the panic on the current thread if
/// the task panicked. Use this to preserve the original panic message in
/// test failures.
pub fn resume_unwind_on_err<T>(outcome: SpawnOutcome<T>) -> T {
    match outcome {
        Ok(v) => v,
        Err(payload) => std::panic::resume_unwind(payload),
    }
}
