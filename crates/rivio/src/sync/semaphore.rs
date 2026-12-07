//! Counting semaphore for limiting concurrency.
//!
//! A [`Semaphore`] maintains a set of permits. Tasks can [`acquire`](Semaphore::acquire)
//! a permit (waiting if none are available) and the permit is returned when the
//! guard is dropped.
//!
//! # Examples
//!
//! ```
//! use rivio::prelude::*;
//! use rivio::sync::Semaphore;
//!
//! # fn main() -> rivio::Result<()> {
//! let executor = Executor::new()?;
//! executor.block_on(async {
//!     let semaphore = Semaphore::new(2);
//!
//!     let guard1 = semaphore.acquire().await;
//!     let guard2 = semaphore.acquire().await;
//!     assert_eq!(semaphore.available_permits(), 0);
//!
//!     drop(guard1);
//!     assert_eq!(semaphore.available_permits(), 1);
//! })?;
//! # Ok(())
//! # }
//! ```

use std::cell::Cell;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use futures_util::future::FusedFuture;
use pin_project::{pin_project, pinned_drop};
use static_assertions::assert_not_impl_any;

use crate::sync::waiter::{WaiterList, WaiterNode, WaiterPoll};

/// A counting semaphore for limiting the number of concurrent operations.
///
/// This type is `!Send` and `!Sync` — it uses no atomics and is designed for
/// single-threaded async code.
#[derive(Debug)]
pub struct Semaphore {
    permits: Cell<usize>,
    waiters: WaiterList,
    _marker: PhantomData<*const ()>,
}

assert_not_impl_any!(Semaphore: Send, Sync);

impl Semaphore {
    /// Creates a new semaphore with the given number of permits.
    pub fn new(permits: usize) -> Self {
        Self {
            permits: Cell::new(permits),
            waiters: WaiterList::new(),
            _marker: PhantomData,
        }
    }

    /// Returns the current number of available permits.
    pub fn available_permits(&self) -> usize {
        self.permits.get()
    }

    /// Adds `n` permits to the semaphore, potentially waking waiting tasks.
    pub fn add_permits(&self, n: usize) {
        self.permits.set(self.permits.get() + n);
        self.wake_waiters();
    }

    /// Attempts to acquire a permit without waiting.
    ///
    /// Returns `None` if no permits are currently available.
    #[inline]
    pub fn try_acquire(&self) -> Option<SemaphoreGuard<'_>> {
        let permits = self.permits.get();
        if permits > 0 {
            self.permits.set(permits - 1);
            Some(SemaphoreGuard { semaphore: self })
        } else {
            None
        }
    }

    /// Acquires a permit, waiting if none are available.
    ///
    /// The returned future completes when a permit has been acquired. The permit
    /// is released when the returned [`SemaphoreGuard`] is dropped.
    pub fn acquire(&self) -> Acquire<'_> {
        Acquire {
            semaphore: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Acquires a permit with priority, waiting if none are available.
    ///
    /// Prioritized waiters are woken before normal [`acquire`](Self::acquire) waiters
    /// when a permit becomes available. Among multiple prioritized waiters, the
    /// most recently registered one is served first (LIFO within the priority tier).
    ///
    /// Use this for latency-sensitive paths that must not be starved by bulk work
    /// sharing the same semaphore.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::sync::Semaphore;
    ///
    /// #[rivio::main]
    /// async fn main() {
    ///     let semaphore = Semaphore::new(1);
    ///
    ///     // Prioritized acquisition when a permit is available completes immediately.
    ///     let guard = semaphore.acquire_prioritized().await;
    ///     assert_eq!(semaphore.available_permits(), 0);
    ///     drop(guard);
    ///     assert_eq!(semaphore.available_permits(), 1);
    /// }
    /// ```
    pub fn acquire_prioritized(&self) -> AcquirePrioritized<'_> {
        AcquirePrioritized {
            semaphore: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Attempts to acquire an owned permit without waiting.
    ///
    /// The returned [`OwnedSemaphoreGuard`] is `'static` and holds an `Rc` to the semaphore.
    /// Returns `None` if no permits are currently available.
    #[inline]
    pub fn try_acquire_owned(self: Rc<Self>) -> Option<OwnedSemaphoreGuard> {
        let permits = self.permits.get();
        if permits > 0 {
            self.permits.set(permits - 1);
            Some(OwnedSemaphoreGuard { semaphore: self })
        } else {
            None
        }
    }

    /// Acquires an owned permit, waiting if none are available.
    ///
    /// The returned future completes when a permit has been acquired. The permit
    /// is released when the returned [`OwnedSemaphoreGuard`] is dropped.
    pub fn acquire_owned(self: Rc<Self>) -> AcquireOwned {
        AcquireOwned {
            semaphore: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Acquires an owned permit with priority, waiting if none are available.
    ///
    /// Combines the semantics of [`acquire_prioritized`](Self::acquire_prioritized)
    /// (front-of-queue insertion) with [`acquire_owned`](Self::acquire_owned)
    /// (`'static` guard holding an `Rc`).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::rc::Rc;
    ///
    /// use rivio::prelude::*;
    /// use rivio::sync::Semaphore;
    ///
    /// #[rivio::main]
    /// async fn main() {
    ///     let semaphore = Rc::new(Semaphore::new(1));
    ///
    ///     let guard = semaphore.clone().acquire_prioritized_owned().await;
    ///     assert_eq!(semaphore.available_permits(), 0);
    ///     drop(guard);
    ///     assert_eq!(semaphore.available_permits(), 1);
    /// }
    /// ```
    pub fn acquire_prioritized_owned(self: Rc<Self>) -> AcquirePrioritizedOwned {
        AcquirePrioritizedOwned {
            semaphore: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Releases a permit and wakes waiting tasks if permits are available.
    #[inline]
    fn release(&self) {
        self.permits.set(self.permits.get() + 1);
        if !self.waiters.is_empty() {
            self.wake_waiters();
        }
    }

    /// Wakes waiters while permits are available.
    fn wake_waiters(&self) {
        while self.permits.get() > 0 {
            if self.waiters.wake_one() {
                self.permits.set(self.permits.get() - 1);
            } else {
                break;
            }
        }
    }
}

/// RAII guard that releases a semaphore permit when dropped.
///
/// Created by [`Semaphore::acquire`] or [`Semaphore::try_acquire`].
#[derive(Debug)]
pub struct SemaphoreGuard<'a> {
    semaphore: &'a Semaphore,
}

assert_not_impl_any!(SemaphoreGuard<'_>: Send, Sync);

impl Drop for SemaphoreGuard<'_> {
    fn drop(&mut self) {
        self.semaphore.release();
    }
}

/// Owned RAII guard that releases a semaphore permit when dropped.
///
/// Created by [`Semaphore::acquire_owned`] or [`Semaphore::try_acquire_owned`].
/// This guard is `'static` because it holds an [`Rc`] to the semaphore.
#[derive(Debug)]
pub struct OwnedSemaphoreGuard {
    semaphore: Rc<Semaphore>,
}

assert_not_impl_any!(OwnedSemaphoreGuard: Send, Sync);

impl Drop for OwnedSemaphoreGuard {
    fn drop(&mut self) {
        self.semaphore.release();
    }
}

/// Future returned by [`Semaphore::acquire`].
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct Acquire<'a> {
    semaphore: &'a Semaphore,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(Acquire<'_>: Send, Sync);

impl<'a> Acquire<'a> {
    #[inline(never)]
    fn poll_slow(
        semaphore: &'a Semaphore,
        node: &WaiterNode,
        terminated: &mut bool,
        cx: &mut Context<'_>,
    ) -> Poll<SemaphoreGuard<'a>> {
        match semaphore.waiters.poll_node(node, cx) {
            WaiterPoll::Notified => {
                *terminated = true;
                Poll::Ready(SemaphoreGuard { semaphore })
            }
            WaiterPoll::Pending => Poll::Pending,
            WaiterPoll::Unregistered => {
                semaphore.waiters.register(node, cx);
                Poll::Pending
            }
        }
    }
}

impl<'a> Future for Acquire<'a> {
    type Output = SemaphoreGuard<'a>;

    #[allow(clippy::inline_always)] // uncontended fast path: single Cell check
    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if !this.node.is_linked() {
            let permits = this.semaphore.permits.get();
            if permits > 0 {
                this.semaphore.permits.set(permits - 1);
                *this.terminated = true;
                return Poll::Ready(SemaphoreGuard {
                    semaphore: this.semaphore,
                });
            }
        }
        Self::poll_slow(this.semaphore, &this.node, this.terminated, cx)
    }
}

impl FusedFuture for Acquire<'_> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

impl fmt::Debug for Acquire<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Acquire").finish_non_exhaustive()
    }
}

#[pinned_drop]
impl PinnedDrop for Acquire<'_> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated && this.semaphore.waiters.cancel(&this.node) {
            this.semaphore.release();
        }
    }
}

/// Future returned by [`Semaphore::acquire_owned`].
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct AcquireOwned {
    semaphore: Rc<Semaphore>,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(AcquireOwned: Send, Sync);

impl AcquireOwned {
    #[inline(never)]
    fn poll_slow(
        semaphore: &Semaphore,
        semaphore_rc: &Rc<Semaphore>,
        node: &WaiterNode,
        terminated: &mut bool,
        cx: &mut Context<'_>,
    ) -> Poll<OwnedSemaphoreGuard> {
        match semaphore.waiters.poll_node(node, cx) {
            WaiterPoll::Notified => {
                *terminated = true;
                Poll::Ready(OwnedSemaphoreGuard {
                    semaphore: semaphore_rc.clone(),
                })
            }
            WaiterPoll::Pending => Poll::Pending,
            WaiterPoll::Unregistered => {
                semaphore.waiters.register(node, cx);
                Poll::Pending
            }
        }
    }
}

impl Future for AcquireOwned {
    type Output = OwnedSemaphoreGuard;

    #[allow(clippy::inline_always)] // uncontended fast path: single Cell check
    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if !this.node.is_linked() {
            let permits = this.semaphore.permits.get();
            if permits > 0 {
                this.semaphore.permits.set(permits - 1);
                *this.terminated = true;
                return Poll::Ready(OwnedSemaphoreGuard {
                    semaphore: this.semaphore.clone(),
                });
            }
        }
        Self::poll_slow(
            this.semaphore,
            this.semaphore,
            &this.node,
            this.terminated,
            cx,
        )
    }
}

impl FusedFuture for AcquireOwned {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

impl fmt::Debug for AcquireOwned {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcquireOwned").finish_non_exhaustive()
    }
}

#[pinned_drop]
impl PinnedDrop for AcquireOwned {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated && this.semaphore.waiters.cancel(&this.node) {
            this.semaphore.release();
        }
    }
}

/// Future returned by [`Semaphore::acquire_prioritized`].
///
/// Prioritized waiters are inserted at the front of the queue and woken before
/// normal [`Acquire`] waiters. Among multiple prioritized waiters, the most
/// recently registered one is served first (LIFO within the priority tier).
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct AcquirePrioritized<'a> {
    semaphore: &'a Semaphore,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(AcquirePrioritized<'_>: Send, Sync);

impl<'a> AcquirePrioritized<'a> {
    #[inline(never)]
    fn poll_slow(
        semaphore: &'a Semaphore,
        node: &WaiterNode,
        terminated: &mut bool,
        cx: &mut Context<'_>,
    ) -> Poll<SemaphoreGuard<'a>> {
        match semaphore.waiters.poll_node(node, cx) {
            WaiterPoll::Notified => {
                *terminated = true;
                Poll::Ready(SemaphoreGuard { semaphore })
            }
            WaiterPoll::Pending => Poll::Pending,
            WaiterPoll::Unregistered => {
                semaphore.waiters.register_front(node, cx);
                Poll::Pending
            }
        }
    }
}

impl<'a> Future for AcquirePrioritized<'a> {
    type Output = SemaphoreGuard<'a>;

    #[allow(clippy::inline_always)] // uncontended fast path: single Cell check
    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if !this.node.is_linked() {
            let permits = this.semaphore.permits.get();
            if permits > 0 {
                this.semaphore.permits.set(permits - 1);
                *this.terminated = true;
                return Poll::Ready(SemaphoreGuard {
                    semaphore: this.semaphore,
                });
            }
        }
        Self::poll_slow(this.semaphore, &this.node, this.terminated, cx)
    }
}

impl FusedFuture for AcquirePrioritized<'_> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

impl fmt::Debug for AcquirePrioritized<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcquirePrioritized").finish_non_exhaustive()
    }
}

#[pinned_drop]
impl PinnedDrop for AcquirePrioritized<'_> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated && this.semaphore.waiters.cancel(&this.node) {
            this.semaphore.release();
        }
    }
}

/// Future returned by [`Semaphore::acquire_prioritized_owned`].
///
/// Combines prioritized queue insertion with an owned `Rc` reference, producing
/// an [`OwnedSemaphoreGuard`] that is `'static`.
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct AcquirePrioritizedOwned {
    semaphore: Rc<Semaphore>,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(AcquirePrioritizedOwned: Send, Sync);

impl AcquirePrioritizedOwned {
    #[inline(never)]
    fn poll_slow(
        semaphore: &Semaphore,
        semaphore_rc: &Rc<Semaphore>,
        node: &WaiterNode,
        terminated: &mut bool,
        cx: &mut Context<'_>,
    ) -> Poll<OwnedSemaphoreGuard> {
        match semaphore.waiters.poll_node(node, cx) {
            WaiterPoll::Notified => {
                *terminated = true;
                Poll::Ready(OwnedSemaphoreGuard {
                    semaphore: semaphore_rc.clone(),
                })
            }
            WaiterPoll::Pending => Poll::Pending,
            WaiterPoll::Unregistered => {
                semaphore.waiters.register_front(node, cx);
                Poll::Pending
            }
        }
    }
}

impl Future for AcquirePrioritizedOwned {
    type Output = OwnedSemaphoreGuard;

    #[allow(clippy::inline_always)] // uncontended fast path: single Cell check
    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if !this.node.is_linked() {
            let permits = this.semaphore.permits.get();
            if permits > 0 {
                this.semaphore.permits.set(permits - 1);
                *this.terminated = true;
                return Poll::Ready(OwnedSemaphoreGuard {
                    semaphore: this.semaphore.clone(),
                });
            }
        }
        Self::poll_slow(
            this.semaphore,
            this.semaphore,
            &this.node,
            this.terminated,
            cx,
        )
    }
}

impl FusedFuture for AcquirePrioritizedOwned {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

impl fmt::Debug for AcquirePrioritizedOwned {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcquirePrioritizedOwned")
            .finish_non_exhaustive()
    }
}

#[pinned_drop]
impl PinnedDrop for AcquirePrioritizedOwned {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated && this.semaphore.waiters.cancel(&this.node) {
            this.semaphore.release();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::{Pin, pin};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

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
    fn test_new_has_permits() {
        let sem = Semaphore::new(5);
        assert_eq!(sem.available_permits(), 5);
    }

    #[test_log::test]
    fn test_try_acquire_success() {
        let sem = Semaphore::new(2);
        let _g1 = sem.try_acquire().expect("should succeed");
        assert_eq!(sem.available_permits(), 1);
        let _g2 = sem.try_acquire().expect("should succeed");
        assert_eq!(sem.available_permits(), 0);
    }

    #[test_log::test]
    fn test_try_acquire_exhausted() {
        let sem = Semaphore::new(1);
        let _g = sem.try_acquire().expect("should succeed");
        assert!(sem.try_acquire().is_none());
    }

    #[test_log::test]
    fn test_guard_releases_on_drop() {
        let sem = Semaphore::new(1);
        {
            let _g = sem.try_acquire().expect("should succeed");
            assert_eq!(sem.available_permits(), 0);
        }
        assert_eq!(sem.available_permits(), 1);
    }

    #[test_log::test]
    fn test_acquire_immediate() {
        let sem = Semaphore::new(1);
        let waker = TestWaker::new();
        let w = waker.waker();

        let fut = pin!(sem.acquire());
        assert!(poll_once(fut, &w).is_ready());
    }

    #[test_log::test]
    fn test_acquire_waits_then_completes() {
        let sem = Semaphore::new(1);
        let waker = TestWaker::new();
        let w = waker.waker();

        let guard = sem.try_acquire().expect("should succeed");

        let mut fut = pin!(sem.acquire());
        assert!(poll_once(fut.as_mut(), &w).is_pending());

        drop(guard);
        assert!(waker.was_woken());

        assert!(poll_once(fut.as_mut(), &w).is_ready());
    }

    #[test_log::test]
    fn test_fifo_ordering() {
        let sem = Semaphore::new(0);

        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        let mut fut1 = pin!(sem.acquire());
        assert!(poll_once(fut1.as_mut(), &w1).is_pending());

        let mut fut2 = pin!(sem.acquire());
        assert!(poll_once(fut2.as_mut(), &w2).is_pending());

        sem.add_permits(1);
        assert!(waker1.was_woken());
        assert!(!waker2.was_woken());

        assert!(poll_once(fut1.as_mut(), &w1).is_ready());
    }

    #[test_log::test]
    fn test_cancellation_no_permit_leak() {
        let sem = Semaphore::new(0);

        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        {
            let mut fut1 = pin!(sem.acquire());
            assert!(poll_once(fut1.as_mut(), &w1).is_pending());
        }

        let mut fut2 = pin!(sem.acquire());
        assert!(poll_once(fut2.as_mut(), &w2).is_pending());

        sem.add_permits(1);
        assert!(waker2.was_woken());

        assert!(poll_once(fut2.as_mut(), &w2).is_ready());
    }

    #[test_log::test]
    fn test_cancel_after_notified_releases_permit() {
        let sem = Semaphore::new(0);
        let waker = TestWaker::new();
        let w = waker.waker();

        {
            let mut fut = pin!(sem.acquire());
            assert!(poll_once(fut.as_mut(), &w).is_pending());

            sem.add_permits(1);
            assert!(waker.was_woken());
        }

        assert_eq!(sem.available_permits(), 1);
    }

    #[test_log::test]
    fn test_add_permits_wakes_multiple() {
        let sem = Semaphore::new(0);

        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        let mut fut1 = pin!(sem.acquire());
        assert!(poll_once(fut1.as_mut(), &w1).is_pending());

        let mut fut2 = pin!(sem.acquire());
        assert!(poll_once(fut2.as_mut(), &w2).is_pending());

        sem.add_permits(2);
        assert!(waker1.was_woken());
        assert!(waker2.was_woken());
    }

    #[test_log::test]
    fn test_try_acquire_owned() {
        let sem = Rc::new(Semaphore::new(1));
        let guard = sem.clone().try_acquire_owned().expect("should succeed");
        assert_eq!(sem.available_permits(), 0);
        drop(guard);
        assert_eq!(sem.available_permits(), 1);
    }

    #[test_log::test]
    fn test_acquire_owned_future() {
        let sem = Rc::new(Semaphore::new(0));
        let waker = TestWaker::new();
        let w = waker.waker();

        let mut fut = pin!(sem.clone().acquire_owned());
        assert!(poll_once(fut.as_mut(), &w).is_pending());

        sem.add_permits(1);
        assert!(waker.was_woken());

        let guard = poll_once(fut.as_mut(), &w);
        assert!(matches!(guard, Poll::Ready(_)));
    }

    #[test_log::test]
    fn test_zero_permits_semaphore() {
        let sem = Semaphore::new(0);
        assert_eq!(sem.available_permits(), 0);
        assert!(sem.try_acquire().is_none());
    }

    #[test_log::test]
    fn test_acquire_prioritized_uncontested() {
        let sem = Semaphore::new(1);
        let waker = TestWaker::new();
        let w = waker.waker();

        let fut = pin!(sem.acquire_prioritized());
        assert!(poll_once(fut, &w).is_ready());
    }

    #[test_log::test]
    fn test_acquire_prioritized_wakes_before_normal() {
        let sem = Semaphore::new(0);

        let normal_waker = TestWaker::new();
        let nw = normal_waker.waker();
        let priority_waker = TestWaker::new();
        let pw = priority_waker.waker();

        // Register a normal waiter first (back of queue).
        let mut normal_fut = pin!(sem.acquire());
        assert!(poll_once(normal_fut.as_mut(), &nw).is_pending());

        // Then register a prioritized waiter (front of queue).
        let mut priority_fut = pin!(sem.acquire_prioritized());
        assert!(poll_once(priority_fut.as_mut(), &pw).is_pending());

        // Release permit — prioritized waiter should be woken first.
        sem.add_permits(1);
        assert!(
            priority_waker.was_woken(),
            "prioritized waiter should be woken before normal waiter"
        );
        assert!(
            !normal_waker.was_woken(),
            "normal waiter should not be woken while prioritized waiter is pending"
        );

        assert!(poll_once(priority_fut.as_mut(), &pw).is_ready());
    }

    #[test_log::test]
    fn test_acquire_prioritized_owned() {
        let sem = Rc::new(Semaphore::new(0));

        let normal_waker = TestWaker::new();
        let nw = normal_waker.waker();
        let priority_waker = TestWaker::new();
        let pw = priority_waker.waker();

        // Normal waiter first.
        let mut normal_fut = pin!(sem.clone().acquire_owned());
        assert!(poll_once(normal_fut.as_mut(), &nw).is_pending());

        // Prioritized waiter second.
        let mut priority_fut = pin!(sem.clone().acquire_prioritized_owned());
        assert!(poll_once(priority_fut.as_mut(), &pw).is_pending());

        // Release — prioritized wakes first.
        sem.add_permits(1);
        assert!(
            priority_waker.was_woken(),
            "prioritized waiter should be woken before normal waiter"
        );
        assert!(
            !normal_waker.was_woken(),
            "normal waiter should not be woken while prioritized waiter is pending"
        );

        assert!(poll_once(priority_fut.as_mut(), &pw).is_ready());
        // Guard is dropped with the Poll temporary — permit is released.

        assert!(
            normal_waker.was_woken(),
            "normal waiter should be woken after prioritized guard is dropped"
        );
        assert!(poll_once(normal_fut.as_mut(), &nw).is_ready());
    }

    #[test_log::test]
    fn test_multiple_prioritized_lifo() {
        let sem = Semaphore::new(0);

        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        // First prioritized waiter.
        let mut fut1 = pin!(sem.acquire_prioritized());
        assert!(poll_once(fut1.as_mut(), &w1).is_pending());

        // Second prioritized waiter (registered later → pushed to front → wakes first).
        let mut fut2 = pin!(sem.acquire_prioritized());
        assert!(poll_once(fut2.as_mut(), &w2).is_pending());

        // Release — most recently registered prioritized waiter wakes first (LIFO).
        sem.add_permits(1);
        assert!(
            waker2.was_woken(),
            "most recently registered prioritized waiter should wake first (LIFO)"
        );
        assert!(
            !waker1.was_woken(),
            "earlier prioritized waiter should not be woken yet"
        );

        assert!(poll_once(fut2.as_mut(), &w2).is_ready());
        // Guard is dropped with the Poll temporary — permit is released.

        assert!(
            waker1.was_woken(),
            "earlier prioritized waiter should be woken after second is released"
        );
        assert!(poll_once(fut1.as_mut(), &w1).is_ready());
    }

    #[test_log::test]
    fn test_cancel_prioritized_releases_permit() {
        let sem = Semaphore::new(0);
        let waker = TestWaker::new();
        let w = waker.waker();

        {
            let mut fut = pin!(sem.acquire_prioritized());
            assert!(poll_once(fut.as_mut(), &w).is_pending());

            sem.add_permits(1);
            assert!(
                waker.was_woken(),
                "waiter should be woken when permit added"
            );
            // Drop the future without polling — permit should be returned.
        }

        assert_eq!(
            sem.available_permits(),
            1,
            "permit should be returned after dropping notified future"
        );
    }
}
