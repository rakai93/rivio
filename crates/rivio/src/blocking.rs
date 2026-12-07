//! Offload blocking work to a dedicated thread and bridge the result back to the executor.
//!
//! rivio is built on a thread-per-core model where all types are `!Send` and `!Sync`.
//! However, some operations are inherently blocking (CPU-bound computation, legacy
//! library calls, filesystem operations without `io_uring` support) and cannot be made async.
//!
//! This module provides two APIs:
//!
//! - [`spawn_blocking`] — spawns a closure on a fresh thread and returns a future that
//!   resolves when the closure completes. Appropriate for infrequent blocking operations.
//! - [`blocking_handle`] — creates a future/completer pair for integrating custom thread
//!   pools (e.g., rayon). The completer can be sent to any thread; calling
//!   [`BlockingCompleter::complete`] wakes the waiting task.
//!
//! # Cross-Thread Wakeup
//!
//! Both APIs rely on the standard [`Waker`] mechanism. When the [`BlockingCompleter`]
//! calls `waker.wake()` from a foreign thread, the task's waker sets `foreign_woken`
//! atomically and writes to the executor's eventfd, causing [`poll_wait`] to return and
//! the task to be re-polled.
//!
//! # Examples
//!
//! ```rust
//! # use rivio::prelude::*;
//! #[rivio::main]
//! async fn main() {
//!     // Offload expensive computation
//!     let result = rivio::spawn_blocking(|| {
//!         (0..1_000_000u64).sum::<u64>()
//!     }).await;
//!
//!     assert_eq!(result, Ok(499_999_500_000));
//! }
//! ```
//!
//! Using [`blocking_handle`] for custom thread pool integration:
//!
//! ```rust
//! # use rivio::prelude::*;
//! use rivio::blocking::blocking_handle;
//!
//! #[rivio::main]
//! async fn main() {
//!     let (handle, completer) = blocking_handle::<u64>();
//!     std::thread::spawn(move || {
//!         let result = (0..1_000u64).sum::<u64>();
//!         completer.complete(result);
//!     });
//!
//!     assert_eq!(handle.await, Ok(499_500));
//! }
//! ```
//!
//! [`Waker`]: std::task::Waker
//! [`poll_wait`]: crate::executor::Executor::block_on

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use static_assertions::assert_impl_all;

/// Error returned by [`BlockingHandle`] if the [`BlockingCompleter`] was dropped
/// without storing a result.
#[derive(Default, Debug, Copy, Clone, PartialEq, Eq, thiserror::Error)]
#[error("blocking completer was dropped without providing a result")]
pub struct BlockingCompleterDropped;

/// A future that resolves when blocking work completes.
///
/// Created by [`spawn_blocking`] or [`blocking_handle`]. The future resolves
/// to the value produced by the blocking closure or passed to
/// [`BlockingCompleter::complete`].
///
/// If the future is dropped, the blocking work is signalled to stop.
/// Since interrupting blocking work is not easily possible, the stop signal
/// must be queried manually via [`BlockingCompleter::should_cancel`].
#[must_use = "futures do nothing unless polled"]
pub struct BlockingHandle<T> {
    inner: Arc<Shared<T>>,
}

impl<T> Future for BlockingHandle<T> {
    type Output = Result<T, BlockingCompleterDropped>;

    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<T, BlockingCompleterDropped>> {
        let mut shared = self
            .inner
            .mutable
            .lock()
            .expect("blocking handle mutex poisoned");
        if let Some(value) = shared.result.take() {
            Poll::Ready(value)
        } else {
            shared.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

impl<T> Drop for BlockingHandle<T> {
    fn drop(&mut self) {
        self.inner.should_cancel.store(true, Ordering::Relaxed);
    }
}

/// Completion handle that can be sent to another thread.
///
/// Calling [`complete`](BlockingCompleter::complete) stores the result and wakes
/// the task waiting on the corresponding [`BlockingHandle`].
///
/// # Examples
///
/// ```rust
/// # use rivio::prelude::*;
/// use rivio::blocking::blocking_handle;
///
/// #[rivio::main]
/// async fn main() {
///     let (handle, completer) = blocking_handle::<String>();
///
///     std::thread::spawn(move || {
///         completer.complete("done".to_owned());
///     });
///
///     assert_eq!(handle.await, Ok("done".to_string()));
/// }
/// ```
pub struct BlockingCompleter<T> {
    inner: Option<Arc<Shared<T>>>,
}

impl<T> BlockingCompleter<T> {
    /// Checks if the block work should be cancelled.
    ///
    /// A blocking task that performs long-running work should check this flag
    /// frequently to determine whether the [`BlockingHandle`] was dropped, so
    /// it can cancel the computation.
    pub fn should_cancel(&self) -> bool {
        self.inner
            .as_ref()
            .is_some_and(|inner| inner.should_cancel.load(Ordering::Relaxed))
    }

    /// Store the result and wake the waiting task.
    ///
    /// This method consumes the completer. If the corresponding [`BlockingHandle`]
    /// has already been dropped (and thus no waker is stored), the result is discarded.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (indicates a panic on the
    /// thread that held the lock).
    pub fn complete(mut self, value: T) {
        let inner = self
            .inner
            .take()
            .expect("inner must be alive since nobody else can take it");
        set_result(&inner, Ok(value));
    }
}

impl<T> Drop for BlockingCompleter<T> {
    fn drop(&mut self) {
        let Some(inner) = self.inner.take() else {
            // Good case: `complete` was called, `inner` is already gone
            return;
        };
        set_result(&inner, Err(BlockingCompleterDropped));
    }
}

assert_impl_all!(BlockingCompleter<i32>: Send);

fn set_result<T>(inner: &Shared<T>, result: Result<T, BlockingCompleterDropped>) {
    let waker = {
        let mut shared = inner
            .mutable
            .lock()
            .expect("blocking completer mutex poisoned");
        shared.result = Some(result);
        shared.waker.take()
    };
    if let Some(waker) = waker {
        tracing::trace!("Waking task from blocking completer");
        waker.wake();
    }
}

struct Shared<T> {
    mutable: Mutex<Mutable<T>>,
    should_cancel: AtomicBool,
}

struct Mutable<T> {
    result: Option<Result<T, BlockingCompleterDropped>>,
    waker: Option<Waker>,
}

/// Create a future/completion pair for bridging blocking work to the executor.
///
/// Returns a [`BlockingHandle`] (the future) and a [`BlockingCompleter`]
/// (the completion handle). The completer is [`Send`] and can be moved to any
/// thread; calling [`BlockingCompleter::complete`] stores the result and wakes
/// the waiting task via the standard [`Waker`] mechanism.
///
/// Use this to integrate custom thread pools:
///
/// ```rust
/// # use rivio::prelude::*;
/// use rivio::blocking::blocking_handle;
///
/// #[rivio::main]
/// async fn main() {
///     let (handle, completer) = blocking_handle::<u64>();
///
///     // Could be rayon::spawn, threadpool::execute, etc.
///     std::thread::spawn(move || {
///         let result = expensive_computation();
///         completer.complete(result);
///     });
///
///     let result = handle.await;
///     assert_eq!(result, Ok(42));
/// }
///
/// fn expensive_computation() -> u64 { 42 }
/// ```
///
/// [`Waker`]: std::task::Waker
pub fn blocking_handle<T: Send + 'static>() -> (BlockingHandle<T>, BlockingCompleter<T>) {
    let shared = Arc::new(Shared {
        mutable: Mutex::new(Mutable {
            result: None,
            waker: None,
        }),
        should_cancel: AtomicBool::new(false),
    });
    (
        BlockingHandle {
            inner: Arc::clone(&shared),
        },
        BlockingCompleter {
            inner: Some(shared),
        },
    )
}

/// Spawn a blocking closure on a new thread.
///
/// Returns a [`BlockingHandle`] that resolves when the closure completes.
///
/// No thread pool is maintained — each call spawns a fresh thread. This is
/// appropriate for infrequent blocking operations. For high-frequency offloading,
/// use [`blocking_handle`] with a user-managed thread pool (e.g., rayon).
///
/// # Examples
///
/// ```rust
/// # use rivio::prelude::*;
/// #[rivio::main]
/// async fn main() {
///     let hash = rivio::spawn_blocking(|| {
///         // Simulate CPU-bound work
///         let mut acc = 0u64;
///         for i in 0..1000 {
///             acc = acc.wrapping_add(i);
///         }
///         acc
///     }).await;
///
///     assert_eq!(hash, Ok(499_500));
/// }
/// ```
pub fn spawn_blocking<F, T>(f: F) -> BlockingHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let (handle, completer) = blocking_handle();
    std::thread::spawn(move || {
        let value = f();
        completer.complete(value);
    });
    tracing::debug!("Spawned blocking thread");
    handle
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake};

    use super::*;

    struct TestWaker {
        woken: AtomicBool,
    }

    impl TestWaker {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                woken: AtomicBool::new(false),
            })
        }

        fn is_woken(&self) -> bool {
            self.woken.load(Ordering::Relaxed)
        }
    }

    impl Wake for TestWaker {
        fn wake(self: Arc<Self>) {
            self.woken.store(true, Ordering::Relaxed);
        }
    }

    /// Static assertion that `BlockingCompleter<T>` is `Send` when `T: Send`.
    #[test_log::test]
    #[allow(clippy::items_after_statements)]
    fn test_completer_is_send() {
        fn assert_send<T: Send>() {}

        assert_send::<BlockingCompleter<i32>>();
        assert_send::<BlockingCompleter<String>>();
        assert_send::<BlockingCompleter<Vec<u8>>>();
    }

    #[test_log::test]
    fn test_handle_returns_pending_before_completion() {
        let (mut handle, _completer) = blocking_handle::<i32>();

        let test_waker = TestWaker::new();
        let waker = Waker::from(Arc::clone(&test_waker));
        let mut cx = Context::from_waker(&waker);

        let result = Pin::new(&mut handle).poll(&mut cx);
        assert_eq!(
            result,
            Poll::Pending,
            "handle should be Pending before completion"
        );
        assert!(!test_waker.is_woken(), "waker should not be called yet");
    }

    #[test_log::test]
    fn test_handle_returns_ready_after_completion() {
        let (mut handle, completer) = blocking_handle::<i32>();

        let test_waker = TestWaker::new();
        let waker = Waker::from(Arc::clone(&test_waker));
        let mut cx = Context::from_waker(&waker);

        // First poll stores the waker
        let result = Pin::new(&mut handle).poll(&mut cx);
        assert_eq!(result, Poll::Pending);

        // Complete from "another thread"
        completer.complete(42);
        assert!(
            test_waker.is_woken(),
            "waker should be called on completion"
        );

        // Second poll returns the value
        let result = Pin::new(&mut handle).poll(&mut cx);
        assert_eq!(
            result,
            Poll::Ready(Ok(42)),
            "handle should return the completed value"
        );
    }

    #[test_log::test]
    fn test_complete_before_first_poll() {
        let (mut handle, completer) = blocking_handle::<&'static str>();

        // Complete before any poll
        completer.complete("early");

        let test_waker = TestWaker::new();
        let waker = Waker::from(Arc::clone(&test_waker));
        let mut cx = Context::from_waker(&waker);

        let result = Pin::new(&mut handle).poll(&mut cx);
        assert_eq!(
            result,
            Poll::Ready(Ok("early")),
            "should return value even if completed before first poll"
        );
    }

    #[test_log::test]
    fn test_complete_without_waker_does_not_panic() {
        let (_handle, completer) = blocking_handle::<i32>();

        // Complete when no waker has been stored (handle never polled)
        completer.complete(99);
        // Should not panic — the value is just stored
    }

    #[test_log::test]
    fn test_dropping_handle_sets_cancel_flag() {
        let (handle, completer) = blocking_handle::<i32>();

        assert!(
            !completer.should_cancel(),
            "should not cancel while handle is alive"
        );
        drop(handle);
        assert!(
            completer.should_cancel(),
            "should cancel after handle is dropped"
        );
    }

    #[test_log::test]
    fn test_handle_errors_if_completer_is_dropped() {
        let (mut handle, completer) = blocking_handle::<i32>();
        drop(completer);

        let test_waker = TestWaker::new();
        let waker = Waker::from(Arc::clone(&test_waker));
        let mut cx = Context::from_waker(&waker);

        let result = Pin::new(&mut handle).poll(&mut cx);
        assert_eq!(
            result,
            Poll::Ready(Err(BlockingCompleterDropped)),
            "handle should be Pending before completion"
        );
    }
}
