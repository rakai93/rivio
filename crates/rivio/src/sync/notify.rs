//! Task notification primitive for signaling between async tasks.
//!
//! [`Notify`] enables one task to wake one or all waiting tasks. It is the
//! async equivalent of a condition variable, without requiring a mutex.
//!
//! # Examples
//!
//! ```
//! use std::rc::Rc;
//!
//! use rivio::prelude::*;
//! use rivio::sync::Notify;
//!
//! # fn main() -> rivio::Result<()> {
//! let executor = Executor::new()?;
//! executor.block_on(async {
//!     let notify = Rc::new(Notify::new());
//!     let notify2 = notify.clone();
//!
//!     let handle = rivio::spawn(async move {
//!         notify2.notified().await;
//!         42
//!     });
//!
//!     // Wake the waiting task
//!     notify.notify_one();
//!
//!     assert_eq!(handle.await, 42);
//! })?;
//! # Ok(())
//! # }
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

/// An async notification primitive for signaling between tasks.
///
/// `Notify` allows a producer to signal one or more consumer tasks that an event
/// has occurred. If [`notify_one`](Notify::notify_one) is called before any task
/// is waiting, the notification is stored and the next call to
/// [`notified`](Notify::notified) completes immediately.
///
/// This type is `!Send` and `!Sync` — it uses no atomics and is designed for
/// single-threaded async code.
pub struct Notify {
    waiters: WaiterList,
    /// Number of pending notifications stored when no waiter was available.
    pending: Cell<usize>,
    _marker: PhantomData<*const ()>,
}

assert_not_impl_any!(Notify: Send, Sync);

impl Notify {
    /// Creates a new `Notify` with no pending notifications.
    pub fn new() -> Self {
        Self {
            waiters: WaiterList::new(),
            pending: Cell::new(0),
            _marker: PhantomData,
        }
    }

    /// Wakes the first waiting task, or stores the notification for the next
    /// call to [`notified`](Notify::notified).
    ///
    /// If multiple tasks are waiting, only the one that registered first (FIFO)
    /// is woken.
    pub fn notify_one(&self) {
        if !self.waiters.wake_one() {
            self.pending.set(self.pending.get() + 1);
        }
    }

    /// Wakes all currently waiting tasks.
    ///
    /// Tasks that call [`notified`](Notify::notified) after this call will
    /// still wait — `notify_all` does not store a pending notification.
    pub fn notify_all(&self) {
        self.waiters.wake_all();
    }

    /// Returns a future that completes when this `Notify` is signaled.
    ///
    /// If a notification is already pending (from a prior [`notify_one`](Notify::notify_one)
    /// call), the future completes immediately.
    pub fn notified(&self) -> Notified<'_> {
        Notified {
            notify: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Returns a `'static` future that completes when this `Notify` is signaled.
    ///
    /// The returned future holds an [`Rc`] internally, keeping the `Notify` alive
    /// for as long as the future exists. This is useful when the future needs to be
    /// stored in a struct, returned from a function, or spawned without lifetime
    /// constraints.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::rc::Rc;
    ///
    /// use rivio::sync::Notify;
    ///
    /// #[rivio::main]
    /// async fn main() {
    ///     let notify = Rc::new(Notify::new());
    ///
    ///     // 'static future — can be stored, returned, or spawned freely
    ///     let fut = notify.clone().notified_owned();
    ///
    ///     let handle = rivio::spawn(async move {
    ///         fut.await;
    ///         42
    ///     });
    ///
    ///     notify.notify_one();
    ///     assert_eq!(handle.await, 42);
    /// }
    /// ```
    pub fn notified_owned(self: Rc<Self>) -> NotifiedOwned {
        NotifiedOwned {
            notify: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }
}

impl Default for Notify {
    fn default() -> Self {
        Self::new()
    }
}

/// Future returned by [`Notify::notified`].
///
/// Completes when the associated [`Notify`] is signaled via [`notify_one`](Notify::notify_one)
/// or [`notify_all`](Notify::notify_all).
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct Notified<'a> {
    notify: &'a Notify,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(Notified<'_>: Send, Sync);

impl Future for Notified<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        poll_notified(this.notify, &this.node, this.terminated, cx)
    }
}

impl FusedFuture for Notified<'_> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

#[pinned_drop]
impl PinnedDrop for Notified<'_> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated {
            cancel_notified(this.notify, &this.node);
        }
    }
}

/// Future returned by [`Notify::notified_owned`].
///
/// Identical to [`Notified`] but holds an [`Rc<Notify>`](Rc) instead of a
/// reference, making the future `'static`. This allows it to be stored in
/// structs, returned from functions, or spawned without lifetime constraints.
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct NotifiedOwned {
    notify: Rc<Notify>,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(NotifiedOwned: Send, Sync);

impl Future for NotifiedOwned {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        poll_notified(this.notify, &this.node, this.terminated, cx)
    }
}

impl FusedFuture for NotifiedOwned {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

#[pinned_drop]
impl PinnedDrop for NotifiedOwned {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated {
            cancel_notified(this.notify, &this.node);
        }
    }
}

#[inline]
fn poll_notified(
    notify: &Notify,
    node: &WaiterNode,
    terminated: &mut bool,
    cx: &mut Context<'_>,
) -> Poll<()> {
    let pending = notify.pending.get();
    if pending > 0 {
        notify.pending.set(pending - 1);
        *terminated = true;
        return Poll::Ready(());
    }

    match notify.waiters.poll_node(node, cx) {
        WaiterPoll::Notified => {
            *terminated = true;
            Poll::Ready(())
        }
        WaiterPoll::Pending => Poll::Pending,
        WaiterPoll::Unregistered => {
            notify.waiters.register(node, cx);
            Poll::Pending
        }
    }
}

fn cancel_notified(notify: &Notify, node: &WaiterNode) {
    if notify.waiters.cancel(node) {
        // We were notified but never polled to completion — return the notification.
        notify.pending.set(notify.pending.get() + 1);
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::{Pin, pin};
    use std::rc::Rc;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use futures_util::future::FusedFuture;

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
    fn test_notify_before_wait() {
        let notify = Notify::new();
        notify.notify_one();

        let waker = TestWaker::new();
        let w = waker.waker();

        let fut = pin!(notify.notified());
        assert_eq!(poll_once(fut, &w), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_wait_then_notify() {
        let notify = Notify::new();
        let waker = TestWaker::new();
        let w = waker.waker();

        let mut fut = pin!(notify.notified());

        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Pending);

        notify.notify_one();
        assert!(waker.was_woken());

        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_multiple_waiters_fifo() {
        let notify = Notify::new();

        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        let mut fut1 = pin!(notify.notified());
        assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Pending);

        let mut fut2 = pin!(notify.notified());
        assert_eq!(poll_once(fut2.as_mut(), &w2), Poll::Pending);

        // First notify wakes first waiter (FIFO)
        notify.notify_one();
        assert!(waker1.was_woken());
        assert!(!waker2.was_woken());

        // Second notify wakes second waiter
        notify.notify_one();
        assert!(waker2.was_woken());
    }

    #[test_log::test]
    fn test_cancelled_waiter_removed() {
        let notify = Notify::new();

        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        // Register first waiter then drop it (O(1) unlink)
        {
            let mut fut1 = pin!(notify.notified());
            assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Pending);
        }

        // Register second waiter
        let mut fut2 = pin!(notify.notified());
        assert_eq!(poll_once(fut2.as_mut(), &w2), Poll::Pending);

        // notify_one wakes second (first is gone)
        notify.notify_one();
        assert!(waker2.was_woken());
        assert_eq!(poll_once(fut2.as_mut(), &w2), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_notify_all() {
        let notify = Notify::new();

        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        let mut fut1 = pin!(notify.notified());
        assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Pending);

        let mut fut2 = pin!(notify.notified());
        assert_eq!(poll_once(fut2.as_mut(), &w2), Poll::Pending);

        notify.notify_all();
        assert!(waker1.was_woken());
        assert!(waker2.was_woken());

        assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Ready(()));
        assert_eq!(poll_once(fut2.as_mut(), &w2), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_drop_notified_future_returns_pending_notification() {
        let notify = Notify::new();
        let waker = TestWaker::new();
        let w = waker.waker();

        {
            let mut fut = pin!(notify.notified());
            assert_eq!(poll_once(fut.as_mut(), &w), Poll::Pending);
            notify.notify_one();
        }

        let fut2 = pin!(notify.notified());
        assert_eq!(poll_once(fut2, &w), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_multiple_pending_notifications() {
        let notify = Notify::new();
        let waker = TestWaker::new();
        let w = waker.waker();

        notify.notify_one();
        notify.notify_one();
        notify.notify_one();

        for _ in 0..3 {
            let fut = pin!(notify.notified());
            assert_eq!(poll_once(fut, &w), Poll::Ready(()));
        }

        let mut fut = pin!(notify.notified());
        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Pending);
    }

    #[test_log::test]
    fn test_notify_all_does_not_store_pending() {
        let notify = Notify::new();
        let waker = TestWaker::new();
        let w = waker.waker();

        notify.notify_all();

        let mut fut = pin!(notify.notified());
        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Pending);
    }

    #[test_log::test]
    fn test_default_impl() {
        let _notify: Notify = Notify::default();
    }

    #[test_log::test]
    fn test_notified_is_terminated_after_notification() {
        let notify = Notify::new();
        notify.notify_one();

        let mut fut = pin!(notify.notified());
        assert!(!fut.is_terminated());

        let waker = TestWaker::new();
        let w = waker.waker();
        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Ready(()));
        assert!(fut.is_terminated());
    }

    #[test_log::test]
    fn test_owned_notify_before_wait() {
        let notify = Rc::new(Notify::new());
        notify.notify_one();

        let waker = TestWaker::new();
        let w = waker.waker();

        let fut = pin!(notify.clone().notified_owned());
        assert_eq!(poll_once(fut, &w), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_owned_wait_then_notify() {
        let notify = Rc::new(Notify::new());
        let waker = TestWaker::new();
        let w = waker.waker();

        let mut fut = pin!(notify.clone().notified_owned());

        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Pending);

        notify.notify_one();
        assert!(waker.was_woken());

        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_owned_notify_all() {
        let notify = Rc::new(Notify::new());

        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        let mut fut1 = pin!(notify.clone().notified_owned());
        assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Pending);

        let mut fut2 = pin!(notify.clone().notified_owned());
        assert_eq!(poll_once(fut2.as_mut(), &w2), Poll::Pending);

        notify.notify_all();
        assert!(waker1.was_woken());
        assert!(waker2.was_woken());

        assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Ready(()));
        assert_eq!(poll_once(fut2.as_mut(), &w2), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_owned_drop_returns_pending_notification() {
        let notify = Rc::new(Notify::new());
        let waker = TestWaker::new();
        let w = waker.waker();

        {
            let mut fut = pin!(notify.clone().notified_owned());
            assert_eq!(poll_once(fut.as_mut(), &w), Poll::Pending);
            notify.notify_one();
        }

        // Notification was returned to pending — next notified completes immediately
        let fut2 = pin!(notify.notified());
        assert_eq!(poll_once(fut2, &w), Poll::Ready(()));
    }

    #[test_log::test]
    fn test_owned_is_terminated() {
        let notify = Rc::new(Notify::new());
        notify.notify_one();

        let mut fut = pin!(notify.clone().notified_owned());
        assert!(!fut.is_terminated());

        let waker = TestWaker::new();
        let w = waker.waker();
        assert_eq!(poll_once(fut.as_mut(), &w), Poll::Ready(()));
        assert!(fut.is_terminated());
    }
}
