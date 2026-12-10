//! One-shot broadcast signal for coordinating multiple tasks.
//!
//! A [`Latch`] is a synchronization primitive that starts in the "open" state and
//! can be triggered exactly once. Once triggered it stays triggered forever — all
//! current and future waiters resolve immediately. This makes it ideal for
//! shutdown coordination, one-time initialization gates, and any scenario where
//! multiple tasks need to observe a single event.
//!
//! # Comparison with [`Notify`](super::Notify)
//!
//! | | `Notify` | `Latch` |
//! |---|----------|---------|
//! | Triggerable | Repeatedly | Once |
//! | Remembers past signals | `notify_one` stores one; `notify_all` does not | Always — once triggered, stays triggered |
//! | Late subscribers | Must register before the signal | Resolve immediately if already triggered |
//!
//! # Examples
//!
//! ## Graceful server shutdown
//!
//! ```
//! use std::rc::Rc;
//!
//! use rivio::prelude::*;
//! use rivio::sync::Latch;
//!
//! #[rivio::main]
//! async fn main() {
//!     let shutdown = Rc::new(Latch::new());
//!
//!     // Simulate spawning connection handlers that watch for shutdown.
//!     let signal = shutdown.clone();
//!     let handler = rivio::spawn(async move {
//!         // Do work until shutdown is triggered...
//!         signal.triggered().await;
//!         "drained"
//!     });
//!
//!     // Trigger shutdown — all Rc clones observe it.
//!     shutdown.trigger();
//!
//!     assert_eq!(handler.await, "drained");
//! }
//! ```
//!
//! ## Late subscribers resolve immediately
//!
//! ```
//! use rivio::prelude::*;
//! use rivio::sync::Latch;
//!
//! #[rivio::main]
//! async fn main() {
//!     let latch = Latch::new();
//!     latch.trigger();
//!
//!     // Created after trigger — resolves immediately.
//!     latch.triggered().await;
//!     assert!(latch.is_triggered());
//! }
//! ```
//!
//! ## Owned futures for spawned tasks
//!
//! [`triggered_owned`](Latch::triggered_owned) returns a `'static` future
//! that can be moved into a spawned task without cloning the `Latch`:
//!
//! ```
//! use std::rc::Rc;
//!
//! use rivio::prelude::*;
//! use rivio::sync::Latch;
//!
//! #[rivio::main]
//! async fn main() {
//!     let latch = Rc::new(Latch::new());
//!
//!     let fut = latch.clone().triggered_owned();
//!     let handle = rivio::spawn(async move {
//!         fut.await;
//!         "done"
//!     });
//!
//!     latch.trigger();
//!     assert_eq!(handle.await, "done");
//! }
//! ```

use std::cell::Cell;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use futures_util::future::FusedFuture;
use pin_project::{pin_project, pinned_drop};
use static_assertions::assert_not_impl_any;

use crate::sync::waiter::{WaiterList, WaiterNode, WaiterPoll};

/// A one-shot broadcast signal.
///
/// Once [`trigger`](Latch::trigger)ed, a `Latch` stays triggered forever.
/// All current waiters are woken, and all future calls to
/// [`triggered`](Latch::triggered) resolve immediately.
///
/// Wrap in `Rc<Latch>` for shared ownership across multiple tasks (same
/// pattern as [`Mutex`](super::Mutex), [`Semaphore`](super::Semaphore),
/// etc.). Use [`triggered_owned`](Latch::triggered_owned) to obtain a
/// `'static` future from an `Rc<Latch>`.
///
/// This type is `!Send` and `!Sync` — it uses no atomics and is designed
/// for single-threaded async code running on a rivio executor.
///
/// # Examples
///
/// ```
/// use rivio::prelude::*;
/// use rivio::sync::Latch;
///
/// #[rivio::main]
/// async fn main() {
///     let latch = Latch::new();
///     assert!(!latch.is_triggered());
///
///     latch.trigger();
///     assert!(latch.is_triggered());
///
///     // Resolves immediately — the latch is already triggered.
///     latch.triggered().await;
/// }
/// ```
pub struct Latch {
    waiters: WaiterList,
    triggered: Cell<bool>,
    _marker: PhantomData<*const ()>,
}

assert_not_impl_any!(Latch: Send, Sync);

impl Latch {
    /// Creates a new latch in the untriggered state.
    #[must_use]
    pub fn new() -> Self {
        Self {
            waiters: WaiterList::new(),
            triggered: Cell::new(false),
            _marker: PhantomData,
        }
    }

    /// Triggers the latch, waking all current waiters.
    ///
    /// Subsequent calls to [`triggered`](Latch::triggered) resolve immediately.
    /// Calling `trigger` on an already-triggered latch is a no-op.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::rc::Rc;
    ///
    /// use rivio::prelude::*;
    /// use rivio::sync::Latch;
    ///
    /// #[rivio::main]
    /// async fn main() {
    ///     let latch = Rc::new(Latch::new());
    ///
    ///     let l2 = latch.clone();
    ///     let handle = rivio::spawn(async move {
    ///         l2.triggered().await;
    ///         42
    ///     });
    ///
    ///     latch.trigger();
    ///     assert_eq!(handle.await, 42);
    /// }
    /// ```
    pub fn trigger(&self) {
        if !self.triggered.get() {
            self.triggered.set(true);
            self.waiters.wake_all();
        }
    }

    /// Returns `true` if the latch has been triggered.
    ///
    /// This is a non-blocking check useful for fast-path decisions.
    #[must_use]
    pub fn is_triggered(&self) -> bool {
        self.triggered.get()
    }

    /// Returns a future that resolves when the latch is triggered.
    ///
    /// If the latch is already triggered, the future resolves immediately
    /// on first poll. Multiple calls to `triggered()` on the same `Latch`
    /// each return an independent future — all resolve when the latch
    /// fires.
    ///
    /// The returned future implements [`FusedFuture`], making it safe for
    /// use with `select!` and `select_biased!`.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::rc::Rc;
    /// use std::time::Duration;
    ///
    /// use rivio::prelude::*;
    /// use rivio::sync::Latch;
    /// use rivio::time::Timer;
    ///
    /// #[rivio::main]
    /// async fn main() {
    ///     let latch = Rc::new(Latch::new());
    ///
    ///     // Race a timeout against the latch.
    ///     let l2 = latch.clone();
    ///     rivio::spawn(async move {
    ///         Timer::new(Duration::from_millis(10)).await.unwrap();
    ///         l2.trigger();
    ///     }).detach();
    ///
    ///     latch.triggered().await;
    ///     assert!(latch.is_triggered());
    /// }
    /// ```
    pub fn triggered(&self) -> Triggered<'_> {
        Triggered {
            latch: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Returns an owned future that resolves when the latch is triggered.
    ///
    /// Like [`triggered`](Latch::triggered), but the returned future is
    /// `'static` — it holds an `Rc` clone and does not borrow `self`. Use
    /// this when the future must outlive the current scope (e.g., when
    /// moved into a spawned task).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::rc::Rc;
    ///
    /// use rivio::prelude::*;
    /// use rivio::sync::Latch;
    ///
    /// #[rivio::main]
    /// async fn main() {
    ///     let latch = Rc::new(Latch::new());
    ///
    ///     // triggered_owned() is 'static — movable into a spawned task.
    ///     let fut = latch.clone().triggered_owned();
    ///     let handle = rivio::spawn(async move {
    ///         fut.await;
    ///         "done"
    ///     });
    ///
    ///     latch.trigger();
    ///     assert_eq!(handle.await, "done");
    /// }
    /// ```
    pub fn triggered_owned(self: Rc<Self>) -> TriggeredOwned {
        TriggeredOwned {
            latch: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }
}

impl Default for Latch {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for Latch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Latch")
            .field("triggered", &self.triggered.get())
            .finish_non_exhaustive()
    }
}

/// Future returned by [`Latch::triggered`].
///
/// Resolves when the associated [`Latch`] is triggered. If the latch is
/// already triggered at the time of first poll, resolves immediately.
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct Triggered<'a> {
    latch: &'a Latch,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(Triggered<'_>: Send, Sync);

impl Future for Triggered<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();

        // Fast path: latch already triggered.
        if this.latch.triggered.get() {
            *this.terminated = true;
            return Poll::Ready(());
        }

        match this.latch.waiters.poll_node(&this.node, cx) {
            WaiterPoll::Notified => {
                *this.terminated = true;
                Poll::Ready(())
            }
            WaiterPoll::Pending => Poll::Pending,
            WaiterPoll::Unregistered => {
                // Double-check after deciding to register — trigger() may have
                // raced between the fast-path check and here.
                if this.latch.triggered.get() {
                    *this.terminated = true;
                    return Poll::Ready(());
                }
                this.latch.waiters.register(&this.node, cx);
                Poll::Pending
            }
        }
    }
}

impl FusedFuture for Triggered<'_> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

#[pinned_drop]
impl PinnedDrop for Triggered<'_> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        // Cancel our waiter node. Unlike Notify, we do NOT need to "return"
        // a notification — the latch stays triggered permanently and any
        // new waiter will see it on the fast path.
        this.latch.waiters.cancel(&this.node);
    }
}

/// Owned future returned by [`Latch::triggered_owned`].
///
/// Identical to [`Triggered`] but holds an `Rc<Latch>`, making it
/// `'static`. This allows it to be moved into spawned tasks or stored in
/// structs without lifetime constraints.
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct TriggeredOwned {
    latch: Rc<Latch>,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(TriggeredOwned: Send, Sync);

impl Future for TriggeredOwned {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();

        if this.latch.triggered.get() {
            *this.terminated = true;
            return Poll::Ready(());
        }

        match this.latch.waiters.poll_node(&this.node, cx) {
            WaiterPoll::Notified => {
                *this.terminated = true;
                Poll::Ready(())
            }
            WaiterPoll::Pending => Poll::Pending,
            WaiterPoll::Unregistered => {
                if this.latch.triggered.get() {
                    *this.terminated = true;
                    return Poll::Ready(());
                }
                this.latch.waiters.register(&this.node, cx);
                Poll::Pending
            }
        }
    }
}

impl FusedFuture for TriggeredOwned {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

#[pinned_drop]
impl PinnedDrop for TriggeredOwned {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        this.latch.waiters.cancel(&this.node);
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Wake, Waker};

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

        fn waker(self: &Arc<Self>) -> Waker {
            Waker::from(self.clone())
        }

        fn was_woken(&self) -> bool {
            self.woken.swap(false, Ordering::Relaxed)
        }
    }

    impl Wake for TestWaker {
        fn wake(self: Arc<Self>) {
            self.woken.store(true, Ordering::Relaxed);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.woken.store(true, Ordering::Relaxed);
        }
    }

    fn poll_once<F: Future>(fut: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
        let mut cx = Context::from_waker(waker);
        fut.poll(&mut cx)
    }

    #[test_log::test]
    fn test_new_is_not_triggered() {
        let latch = Latch::new();
        assert!(!latch.is_triggered());
    }

    #[test_log::test]
    fn test_trigger_sets_state() {
        let latch = Latch::new();
        latch.trigger();
        assert!(latch.is_triggered());
    }

    #[test_log::test]
    fn test_double_trigger_is_noop() {
        let latch = Latch::new();
        latch.trigger();
        latch.trigger(); // should not panic or change behavior
        assert!(latch.is_triggered());
    }

    #[test_log::test]
    fn test_triggered_resolves_immediately_when_already_triggered() {
        let latch = Latch::new();
        latch.trigger();

        let tw = TestWaker::new();
        let w = tw.waker();

        let fut = pin!(latch.triggered());
        assert_eq!(poll_once(fut, &w), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_triggered_pends_then_resolves_on_trigger() {
        let latch = Latch::new();
        let tw = TestWaker::new();
        let w = tw.waker();

        let mut fut = pin!(latch.triggered());

        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Pending);

        latch.trigger();
        assert!(tw.was_woken());

        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_multiple_waiters_all_wake() {
        let latch = Latch::new();

        let tw1 = TestWaker::new();
        let w1 = tw1.waker();
        let tw2 = TestWaker::new();
        let w2 = tw2.waker();
        let tw3 = TestWaker::new();
        let w3 = tw3.waker();

        let mut fut1 = pin!(latch.triggered());
        assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Pending);

        let mut fut2 = pin!(latch.triggered());
        assert_eq!(poll_once(fut2.as_mut(), &w2), Poll::Pending);

        let mut fut3 = pin!(latch.triggered());
        assert_eq!(poll_once(fut3.as_mut(), &w3), Poll::Pending);

        latch.trigger();

        assert!(tw1.was_woken());
        assert!(tw2.was_woken());
        assert!(tw3.was_woken());

        assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Ready(()));
        assert_eq!(poll_once(fut2.as_mut(), &w2), Poll::Ready(()));
        assert_eq!(poll_once(fut3.as_mut(), &w3), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_rc_shares_state() {
        let latch = Rc::new(Latch::new());
        let clone = Rc::clone(&latch);

        let tw = TestWaker::new();
        let w = tw.waker();

        let mut fut = pin!(clone.triggered());
        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Pending);

        // Trigger through the original — clone's waiter is woken.
        latch.trigger();
        assert!(tw.was_woken());
        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Ready(()));
        assert!(clone.is_triggered());
    }

    #[test_log::test]
    fn test_late_subscriber_after_trigger() {
        let latch = Latch::new();
        latch.trigger();

        // Create a future AFTER triggering.
        let tw = TestWaker::new();
        let w = tw.waker();

        let fut = pin!(latch.triggered());
        assert_eq!(poll_once(fut, &w), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_cancelled_waiter_does_not_interfere() {
        let latch = Latch::new();
        let tw1 = TestWaker::new();
        let w1 = tw1.waker();
        let tw2 = TestWaker::new();
        let w2 = tw2.waker();

        // Register first waiter then drop it.
        {
            let mut fut = pin!(latch.triggered());
            assert_eq!(poll_once(fut.as_mut(), &w1), Poll::Pending);
        }

        // Register second waiter.
        let mut fut2 = pin!(latch.triggered());
        assert_eq!(poll_once(fut2.as_mut(), &w2), Poll::Pending);

        // Trigger — only second waiter remains.
        latch.trigger();
        assert!(tw2.was_woken());
        assert_eq!(poll_once(fut2.as_mut(), &w2), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_fused_future_is_terminated() {
        let latch = Latch::new();
        latch.trigger();

        let mut fut = pin!(latch.triggered());
        assert!(!fut.is_terminated());

        let tw = TestWaker::new();
        let w = tw.waker();
        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Ready(()));
        assert!(fut.is_terminated());
    }

    #[test_log::test]
    fn test_default_creates_untriggered() {
        let latch = Latch::default();
        assert!(!latch.is_triggered());
    }

    #[test_log::test]
    fn test_debug_shows_triggered_state() {
        let latch = Latch::new();
        let debug = format!("{latch:?}");
        assert!(
            debug.contains("triggered: false") && debug.contains(".."),
            "got: {debug}"
        );

        latch.trigger();
        let debug = format!("{latch:?}");
        assert!(
            debug.contains("triggered: true") && debug.contains(".."),
            "got: {debug}"
        );
    }

    #[test_log::test]
    fn test_triggered_owned_resolves_immediately_when_triggered() {
        let latch = Rc::new(Latch::new());
        latch.trigger();

        let tw = TestWaker::new();
        let w = tw.waker();

        let fut = pin!(latch.triggered_owned());
        assert_eq!(poll_once(fut, &w), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_triggered_owned_pends_then_resolves() {
        let latch = Rc::new(Latch::new());
        let tw = TestWaker::new();
        let w = tw.waker();

        let mut fut = pin!(latch.clone().triggered_owned());
        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Pending);

        latch.trigger();
        assert!(tw.was_woken());
        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_triggered_owned_is_static() {
        let latch = Rc::new(Latch::new());
        // The future outlives the original handle — consuming the Rc is fine.
        let mut fut = pin!(latch.triggered_owned());

        let tw = TestWaker::new();
        let w = tw.waker();

        // The future still works because it holds its own Rc.
        // No trigger source remains — just verify it doesn't panic.
        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Pending);
    }

    #[test_log::test]
    fn test_triggered_owned_fused_future() {
        let latch = Rc::new(Latch::new());
        latch.trigger();

        let mut fut = pin!(latch.triggered_owned());
        assert!(!fut.is_terminated());

        let tw = TestWaker::new();
        let w = tw.waker();
        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Ready(()));
        assert!(fut.is_terminated());
    }

    #[test_log::test]
    fn test_triggered_owned_cancelled_cleanly() {
        let latch = Rc::new(Latch::new());
        let tw = TestWaker::new();
        let w = tw.waker();

        // Register and then drop — should not affect other waiters.
        {
            let mut fut = pin!(latch.clone().triggered_owned());
            assert_eq!(poll_once(fut.as_mut(), &w), Poll::Pending);
        }

        // A borrowed waiter still works after the owned one was cancelled.
        let mut fut = pin!(latch.triggered());
        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Pending);

        latch.trigger();
        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Ready(()));
    }
}
