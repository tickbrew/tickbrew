//! The two edges where native and browser differ: spawning a local task and a timeout. Everything else in the
//! worker is one code path. Natively the tasks run on the worker thread's tokio `LocalSet`; in a browser they run
//! on the page's event loop through `wasm_bindgen_futures::spawn_local`, and the timer is the page's `setTimeout`.

use std::{future::Future, time::Duration};

/// A spawned task that can be aborted; dropping it does not abort the task.
pub(super) struct Task(Inner);

#[cfg(not(target_arch = "wasm32"))]
type Inner = tokio::task::AbortHandle;
#[cfg(target_arch = "wasm32")]
type Inner = futures_util::future::AbortHandle;

impl Task {
    pub(super) fn abort(&self) {
        self.0.abort();
    }
}

/// Spawns `future` on the current thread's local executor.
#[cfg(not(target_arch = "wasm32"))]
pub(super) fn spawn_local(future: impl Future<Output = ()> + 'static) -> Task {
    Task(tokio::task::spawn_local(future).abort_handle())
}

/// Spawns `future` on the page's event loop.
#[cfg(target_arch = "wasm32")]
pub(super) fn spawn_local(future: impl Future<Output = ()> + 'static) -> Task {
    let (future, handle) = futures_util::future::abortable(future);
    wasm_bindgen_futures::spawn_local(async move {
        let _ = future.await;
    });
    Task(handle)
}

/// The deadline of [`timeout`] passed first.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Elapsed;

#[cfg(not(target_arch = "wasm32"))]
pub(super) async fn timeout<F: Future>(limit: Duration, future: F) -> Result<F::Output, Elapsed> {
    tokio::time::timeout(limit, future)
        .await
        .map_err(|_| Elapsed)
}

#[cfg(target_arch = "wasm32")]
pub(super) async fn timeout<F: Future>(limit: Duration, future: F) -> Result<F::Output, Elapsed> {
    use futures_util::future::{Either, select};
    let future = std::pin::pin!(future);
    let timer = std::pin::pin!(gloo_timers::future::sleep(limit));
    match select(future, timer).await {
        Either::Left((output, _)) => Ok(output),
        Either::Right(_) => Err(Elapsed),
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_future_that_finishes_in_time_is_returned() {
        let ok = timeout(Duration::from_secs(1), async { 7 }).await;
        assert_eq!(ok, Ok(7));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_future_that_never_finishes_elapses() {
        let late = timeout(Duration::from_secs(1), std::future::pending::<()>()).await;
        assert_eq!(late, Err(Elapsed));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_aborted_task_never_finishes() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let (tx, rx) = tokio::sync::oneshot::channel::<()>();
                let task = spawn_local(async move {
                    std::future::pending::<()>().await;
                    let _ = tx.send(());
                });
                task.abort();
                // The aborted future is dropped, so its sender is dropped without sending.
                assert!(rx.await.is_err());
            })
            .await;
    }
}
