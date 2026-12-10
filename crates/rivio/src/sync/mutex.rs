//! Async mutex for protecting shared state across `.await` points.
//!
//! A [`Mutex`] provides mutual exclusion: only one task can hold the lock at a time.
//! Unlike `std::sync::Mutex`, this mutex is designed for async code — holding the lock
//! across `.await` points is safe and expected.
//!
//! # Examples
//!
//! ```
//! use rivio::prelude::*;
//! use rivio::sync::Mutex;
//!
//! # fn main() -> rivio::Result<()> {
//! let executor = Executor::new()?;
//! executor.block_on(async {
//!     let mutex = Mutex::new(vec![1, 2, 3]);
//!
//!     let mut guard = mutex.lock().await;
//!     guard.push(4);
//!     assert_eq!(&*guard, &[1, 2, 3, 4]);
//! })?;
//! # Ok(())
//! # }
//! ```

use std::cell::{Cell, UnsafeCell};
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use futures_util::future::FusedFuture;
use pin_project::{pin_project, pinned_drop};
use static_assertions::assert_not_impl_any;

use crate::sync::waiter::{WaiterList, WaiterNode, WaiterPoll};

/// An async mutex for protecting shared state.
///
/// This type is `!Send` and `!Sync` — it uses no atomics and is designed for
/// single-threaded async code. It is safe to hold the lock across `.await` points.
pub struct Mutex<T> {
    locked: Cell<bool>,
    data: UnsafeCell<T>,
    waiters: WaiterList,
    _marker: PhantomData<*const ()>,
}

assert_not_impl_any!(Mutex<()>: Send, Sync);

impl<T: std::fmt::Debug> std::fmt::Debug for Mutex<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut d = f.debug_struct("Mutex");
        if self.locked.get() {
            d.field("data", &"<locked>");
        } else {
            // SAFETY: not locked, so no outstanding mutable reference
            d.field("data", unsafe { &*self.data.get() });
        }
        d.finish_non_exhaustive()
    }
}

impl<T> Mutex<T> {
    /// Creates a new mutex wrapping the given value.
    pub fn new(value: T) -> Self {
        Self {
            locked: Cell::new(false),
            data: UnsafeCell::new(value),
            waiters: WaiterList::new(),
            _marker: PhantomData,
        }
    }

    /// Attempts to lock the mutex without waiting.
    ///
    /// Returns `None` if the lock is currently held by another guard.
    #[inline]
    pub fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
        if self.locked.get() {
            None
        } else {
            self.locked.set(true);
            Some(MutexGuard { mutex: self })
        }
    }

    /// Acquires the lock, waiting if it is currently held.
    ///
    /// The returned future completes when the lock has been locked.
    pub fn lock(&self) -> MutexLock<'_, T> {
        MutexLock {
            mutex: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Attempts to lock the mutex with owned access, without waiting.
    ///
    /// The returned [`OwnedMutexGuard`] is `'static` and holds an `Rc` to the mutex.
    /// Returns `None` if the lock is currently held.
    #[inline]
    pub fn try_lock_owned(self: Rc<Self>) -> Option<OwnedMutexGuard<T>> {
        if self.locked.get() {
            None
        } else {
            self.locked.set(true);
            Some(OwnedMutexGuard { mutex: self })
        }
    }

    /// Acquires an owned lock, waiting if it is currently held.
    ///
    /// The returned future completes when the lock has been locked.
    pub fn lock_owned(self: Rc<Self>) -> MutexLockOwned<T> {
        MutexLockOwned {
            mutex: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Acquires the lock with priority, waiting if it is currently held.
    ///
    /// Prioritized waiters are woken before normal [`lock`](Self::lock) waiters
    /// when the lock becomes available. Among multiple prioritized waiters, the
    /// most recently registered one is served first (LIFO within priority tier).
    ///
    /// Use this for latency-sensitive paths that must not be starved by bulk
    /// work holding the same lock.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::sync::Mutex;
    ///
    /// #[rivio::main]
    /// async fn main() {
    ///     let mutex = Mutex::new(0);
    ///     let mut guard = mutex.lock_prioritized().await;
    ///     *guard += 1;
    ///     assert_eq!(*guard, 1);
    /// }
    /// ```
    pub fn lock_prioritized(&self) -> MutexLockPrioritized<'_, T> {
        MutexLockPrioritized {
            mutex: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Acquires an owned lock with priority, waiting if it is currently held.
    ///
    /// Combines the semantics of [`lock_prioritized`](Self::lock_prioritized)
    /// (front-of-queue insertion) with [`lock_owned`](Self::lock_owned)
    /// (`'static` guard holding an `Rc`).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::rc::Rc;
    ///
    /// use rivio::prelude::*;
    /// use rivio::sync::Mutex;
    ///
    /// #[rivio::main]
    /// async fn main() {
    ///     let mutex = Rc::new(Mutex::new(0));
    ///     let mut guard = mutex.clone().lock_prioritized_owned().await;
    ///     *guard += 1;
    ///     assert_eq!(*guard, 1);
    /// }
    /// ```
    pub fn lock_prioritized_owned(self: Rc<Self>) -> MutexLockPrioritizedOwned<T> {
        MutexLockPrioritizedOwned {
            mutex: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Consumes the mutex and returns the inner value.
    ///
    /// This method does not require locking since consuming guarantees unique access.
    pub fn into_inner(self) -> T {
        self.data.into_inner()
    }

    /// Returns a mutable reference to the inner value.
    ///
    /// This method does not require locking since `&mut self` guarantees unique access.
    pub fn get_mut(&mut self) -> &mut T {
        self.data.get_mut()
    }

    /// Unlocks the mutex and wakes the next waiter if any.
    fn unlock(&self) {
        self.locked.set(false);
        if self.waiters.wake_one() {
            self.locked.set(true);
        }
    }
}

/// RAII guard that releases the mutex when dropped.
///
/// Created by [`Mutex::lock`] or [`Mutex::try_lock`].
/// Provides `Deref` and `DerefMut` access to the protected data.
pub struct MutexGuard<'a, T> {
    mutex: &'a Mutex<T>,
}

assert_not_impl_any!(MutexGuard<'_, ()>: Send, Sync);

impl<T: std::fmt::Debug> std::fmt::Debug for MutexGuard<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&**self, f)
    }
}

impl<T> Deref for MutexGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        // SAFETY: The guard guarantees exclusive access; the mutex is locked.
        unsafe { &*self.mutex.data.get() }
    }
}

impl<T> DerefMut for MutexGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: The guard guarantees exclusive access; the mutex is locked.
        unsafe { &mut *self.mutex.data.get() }
    }
}

impl<T> Drop for MutexGuard<'_, T> {
    fn drop(&mut self) {
        self.mutex.unlock();
    }
}

/// Owned RAII guard that releases the mutex when dropped.
///
/// Created by [`Mutex::lock_owned`] or [`Mutex::try_lock_owned`].
/// This guard is `'static` because it holds an [`Rc`] to the mutex.
pub struct OwnedMutexGuard<T> {
    mutex: Rc<Mutex<T>>,
}

assert_not_impl_any!(OwnedMutexGuard<()>: Send, Sync);

impl<T: std::fmt::Debug> std::fmt::Debug for OwnedMutexGuard<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&**self, f)
    }
}

impl<T> Deref for OwnedMutexGuard<T> {
    type Target = T;

    fn deref(&self) -> &T {
        // SAFETY: The guard guarantees exclusive access; the mutex is locked.
        unsafe { &*self.mutex.data.get() }
    }
}

impl<T> DerefMut for OwnedMutexGuard<T> {
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: The guard guarantees exclusive access; the mutex is locked.
        unsafe { &mut *self.mutex.data.get() }
    }
}

impl<T> Drop for OwnedMutexGuard<T> {
    fn drop(&mut self) {
        self.mutex.unlock();
    }
}

/// Future returned by [`Mutex::lock`].
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct MutexLock<'a, T> {
    mutex: &'a Mutex<T>,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(MutexLock<'_, ()>: Send, Sync);

#[inline(never)]
fn poll_slow_lock<'a, T>(
    mutex: &'a Mutex<T>,
    node: &WaiterNode,
    terminated: &mut bool,
    cx: &mut Context<'_>,
) -> Poll<MutexGuard<'a, T>> {
    match mutex.waiters.poll_node(node, cx) {
        WaiterPoll::Notified => {
            *terminated = true;
            Poll::Ready(MutexGuard { mutex })
        }
        WaiterPoll::Pending => Poll::Pending,
        WaiterPoll::Unregistered => {
            mutex.waiters.register(node, cx);
            Poll::Pending
        }
    }
}

impl<'a, T> Future for MutexLock<'a, T> {
    type Output = MutexGuard<'a, T>;

    #[allow(clippy::inline_always)] // uncontended fast path: single Cell check
    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if !this.node.is_linked() && !*this.terminated && !this.mutex.locked.get() {
            this.mutex.locked.set(true);
            *this.terminated = true;
            return Poll::Ready(MutexGuard { mutex: this.mutex });
        }
        poll_slow_lock(this.mutex, &this.node, this.terminated, cx)
    }
}

impl<T> FusedFuture for MutexLock<'_, T> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

impl<T> fmt::Debug for MutexLock<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MutexLock").finish_non_exhaustive()
    }
}

#[pinned_drop]
impl<T> PinnedDrop for MutexLock<'_, T> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated && this.mutex.waiters.cancel(&this.node) {
            this.mutex.unlock();
        }
    }
}

/// Future returned by [`Mutex::lock_owned`].
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct MutexLockOwned<T> {
    mutex: Rc<Mutex<T>>,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(MutexLockOwned<()>: Send, Sync);

#[inline(never)]
fn poll_slow_lock_owned<T>(
    mutex: &Rc<Mutex<T>>,
    node: &WaiterNode,
    terminated: &mut bool,
    cx: &mut Context<'_>,
) -> Poll<OwnedMutexGuard<T>> {
    match mutex.waiters.poll_node(node, cx) {
        WaiterPoll::Notified => {
            *terminated = true;
            Poll::Ready(OwnedMutexGuard {
                mutex: mutex.clone(),
            })
        }
        WaiterPoll::Pending => Poll::Pending,
        WaiterPoll::Unregistered => {
            mutex.waiters.register(node, cx);
            Poll::Pending
        }
    }
}

impl<T> Future for MutexLockOwned<T> {
    type Output = OwnedMutexGuard<T>;

    #[allow(clippy::inline_always)] // uncontended fast path: single Cell check
    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if !this.node.is_linked() && !*this.terminated && !this.mutex.locked.get() {
            this.mutex.locked.set(true);
            *this.terminated = true;
            return Poll::Ready(OwnedMutexGuard {
                mutex: this.mutex.clone(),
            });
        }
        poll_slow_lock_owned(this.mutex, &this.node, this.terminated, cx)
    }
}

impl<T> FusedFuture for MutexLockOwned<T> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

impl<T> fmt::Debug for MutexLockOwned<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MutexLockOwned").finish_non_exhaustive()
    }
}

#[pinned_drop]
impl<T> PinnedDrop for MutexLockOwned<T> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated && this.mutex.waiters.cancel(&this.node) {
            this.mutex.unlock();
        }
    }
}

/// Future returned by [`Mutex::lock_prioritized`].
///
/// Behaves like [`MutexLock`] but inserts the waiter at the front of the queue,
/// so it is woken before any normal [`lock`](Mutex::lock) waiters.
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct MutexLockPrioritized<'a, T> {
    mutex: &'a Mutex<T>,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(MutexLockPrioritized<'_, ()>: Send, Sync);

#[inline(never)]
fn poll_slow_lock_prioritized<'a, T>(
    mutex: &'a Mutex<T>,
    node: &WaiterNode,
    terminated: &mut bool,
    cx: &mut Context<'_>,
) -> Poll<MutexGuard<'a, T>> {
    match mutex.waiters.poll_node(node, cx) {
        WaiterPoll::Notified => {
            *terminated = true;
            Poll::Ready(MutexGuard { mutex })
        }
        WaiterPoll::Pending => Poll::Pending,
        WaiterPoll::Unregistered => {
            mutex.waiters.register_front(node, cx);
            Poll::Pending
        }
    }
}

impl<'a, T> Future for MutexLockPrioritized<'a, T> {
    type Output = MutexGuard<'a, T>;

    #[allow(clippy::inline_always)] // uncontended fast path: single Cell check
    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if !this.node.is_linked() && !*this.terminated && !this.mutex.locked.get() {
            this.mutex.locked.set(true);
            *this.terminated = true;
            return Poll::Ready(MutexGuard { mutex: this.mutex });
        }
        poll_slow_lock_prioritized(this.mutex, &this.node, this.terminated, cx)
    }
}

impl<T> FusedFuture for MutexLockPrioritized<'_, T> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

impl<T> fmt::Debug for MutexLockPrioritized<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MutexLockPrioritized")
            .finish_non_exhaustive()
    }
}

#[pinned_drop]
impl<T> PinnedDrop for MutexLockPrioritized<'_, T> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated && this.mutex.waiters.cancel(&this.node) {
            this.mutex.unlock();
        }
    }
}

/// Future returned by [`Mutex::lock_prioritized_owned`].
///
/// Behaves like [`MutexLockOwned`] but inserts the waiter at the front of the queue,
/// so it is woken before any normal [`lock_owned`](Mutex::lock_owned) waiters.
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct MutexLockPrioritizedOwned<T> {
    mutex: Rc<Mutex<T>>,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(MutexLockPrioritizedOwned<()>: Send, Sync);

#[inline(never)]
fn poll_slow_lock_prioritized_owned<T>(
    mutex: &Rc<Mutex<T>>,
    node: &WaiterNode,
    terminated: &mut bool,
    cx: &mut Context<'_>,
) -> Poll<OwnedMutexGuard<T>> {
    match mutex.waiters.poll_node(node, cx) {
        WaiterPoll::Notified => {
            *terminated = true;
            Poll::Ready(OwnedMutexGuard {
                mutex: mutex.clone(),
            })
        }
        WaiterPoll::Pending => Poll::Pending,
        WaiterPoll::Unregistered => {
            mutex.waiters.register_front(node, cx);
            Poll::Pending
        }
    }
}

impl<T> Future for MutexLockPrioritizedOwned<T> {
    type Output = OwnedMutexGuard<T>;

    #[allow(clippy::inline_always)] // uncontended fast path: single Cell check
    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if !this.node.is_linked() && !*this.terminated && !this.mutex.locked.get() {
            this.mutex.locked.set(true);
            *this.terminated = true;
            return Poll::Ready(OwnedMutexGuard {
                mutex: this.mutex.clone(),
            });
        }
        poll_slow_lock_prioritized_owned(this.mutex, &this.node, this.terminated, cx)
    }
}

impl<T> FusedFuture for MutexLockPrioritizedOwned<T> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

impl<T> fmt::Debug for MutexLockPrioritizedOwned<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MutexLockPrioritizedOwned")
            .finish_non_exhaustive()
    }
}

#[pinned_drop]
impl<T> PinnedDrop for MutexLockPrioritizedOwned<T> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated && this.mutex.waiters.cancel(&this.node) {
            this.mutex.unlock();
        }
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
    fn test_new_unlocked() {
        let mutex = Mutex::new(42);
        assert!(mutex.try_lock().is_some());
    }

    #[test_log::test]
    fn test_try_lock_when_locked() {
        let mutex = Mutex::new(42);
        let _guard = mutex.try_lock().expect("should succeed");
        assert!(mutex.try_lock().is_none());
    }

    #[test_log::test]
    fn test_guard_releases_on_drop() {
        let mutex = Mutex::new(42);
        {
            let _guard = mutex.try_lock().expect("should succeed");
            assert!(mutex.try_lock().is_none());
        }
        assert!(mutex.try_lock().is_some());
    }

    #[test_log::test]
    fn test_deref_access() {
        let mutex = Mutex::new(vec![1, 2, 3]);
        let guard = mutex.try_lock().expect("should succeed");
        assert_eq!(&*guard, &[1, 2, 3]);
    }

    #[test_log::test]
    fn test_deref_mut_access() {
        let mutex = Mutex::new(vec![1, 2, 3]);
        let mut guard = mutex.try_lock().expect("should succeed");
        guard.push(4);
        assert_eq!(&*guard, &[1, 2, 3, 4]);
    }

    #[test_log::test]
    fn test_lock_immediate() {
        let mutex = Mutex::new(42);
        let waker = TestWaker::new();
        let w = waker.waker();

        let mut fut = pin!(mutex.lock());
        let guard = match poll_once(fut.as_mut(), &w) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready, got Pending"),
        };
        assert_eq!(*guard, 42);
    }

    #[test_log::test]
    fn test_lock_waits_then_completes() {
        let mutex = Mutex::new(42);
        let waker = TestWaker::new();
        let w = waker.waker();

        let guard = mutex.try_lock().expect("should succeed");

        let mut fut = pin!(mutex.lock());
        assert!(poll_once(fut.as_mut(), &w).is_pending());

        drop(guard);
        assert!(waker.was_woken());

        let guard = match poll_once(fut.as_mut(), &w) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready, got Pending"),
        };
        assert_eq!(*guard, 42);
    }

    #[test_log::test]
    fn test_fifo_ordering() {
        let mutex = Mutex::new(0u32);

        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        let guard = mutex.try_lock().expect("should succeed");

        let mut fut1 = pin!(mutex.lock());
        assert!(poll_once(fut1.as_mut(), &w1).is_pending());

        let mut fut2 = pin!(mutex.lock());
        assert!(poll_once(fut2.as_mut(), &w2).is_pending());

        drop(guard);
        assert!(waker1.was_woken());
        assert!(!waker2.was_woken());

        let guard1 = match poll_once(fut1.as_mut(), &w1) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        drop(guard1);

        assert!(waker2.was_woken());
        match poll_once(fut2.as_mut(), &w2) {
            Poll::Ready(_) => {}
            Poll::Pending => panic!("expected Ready"),
        }
    }

    #[test_log::test]
    fn test_cancellation() {
        let mutex = Mutex::new(0);
        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        let guard = mutex.try_lock().expect("should succeed");

        {
            let mut fut1 = pin!(mutex.lock());
            assert!(poll_once(fut1.as_mut(), &w1).is_pending());
        }

        let mut fut2 = pin!(mutex.lock());
        assert!(poll_once(fut2.as_mut(), &w2).is_pending());

        drop(guard);
        assert!(waker2.was_woken());
        match poll_once(fut2.as_mut(), &w2) {
            Poll::Ready(_) => {}
            Poll::Pending => panic!("expected Ready"),
        }
    }

    #[test_log::test]
    fn test_cancel_after_notified_unlocks() {
        let mutex = Mutex::new(0);
        let waker = TestWaker::new();
        let w = waker.waker();

        let guard = mutex.try_lock().expect("should succeed");

        {
            let mut fut = pin!(mutex.lock());
            assert!(poll_once(fut.as_mut(), &w).is_pending());

            drop(guard);
            assert!(waker.was_woken());
        }

        assert!(mutex.try_lock().is_some());
    }

    #[test_log::test]
    fn test_into_inner() {
        let mutex = Mutex::new(vec![1, 2, 3]);
        let inner = mutex.into_inner();
        assert_eq!(inner, vec![1, 2, 3]);
    }

    #[test_log::test]
    fn test_get_mut() {
        let mut mutex = Mutex::new(42);
        *mutex.get_mut() = 99;
        let guard = mutex.try_lock().expect("should succeed");
        assert_eq!(*guard, 99);
    }

    #[test_log::test]
    fn test_try_lock_owned() {
        let mutex = Rc::new(Mutex::new(42));
        let guard = mutex.clone().try_lock_owned().expect("should succeed");
        assert_eq!(*guard, 42);
        assert!(mutex.clone().try_lock_owned().is_none());
        drop(guard);
        assert!(mutex.clone().try_lock_owned().is_some());
    }

    #[test_log::test]
    fn test_lock_owned_future() {
        let mutex = Rc::new(Mutex::new(42));
        let waker = TestWaker::new();
        let w = waker.waker();

        let guard = mutex.clone().try_lock_owned().expect("should succeed");

        let mut fut = pin!(mutex.clone().lock_owned());
        assert!(poll_once(fut.as_mut(), &w).is_pending());

        drop(guard);
        assert!(waker.was_woken());

        let guard = match poll_once(fut.as_mut(), &w) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready, got Pending"),
        };
        assert_eq!(*guard, 42);
        let _boxed: Box<OwnedMutexGuard<i32>> = Box::new(guard);
    }

    #[test_log::test]
    fn test_debug_impl() {
        let mutex = Mutex::new(42);
        let s = format!("{mutex:?}");
        assert!(s.contains("42"));

        let _guard = mutex.try_lock().unwrap();
        let s = format!("{mutex:?}");
        assert!(s.contains("locked"));
    }

    #[test_log::test]
    fn test_lock_prioritized_uncontested() {
        let mutex = Mutex::new(42);
        let waker = TestWaker::new();
        let w = waker.waker();

        let mut fut = pin!(mutex.lock_prioritized());
        let guard = match poll_once(fut.as_mut(), &w) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        assert_eq!(*guard, 42);
    }

    #[test_log::test]
    fn test_lock_prioritized_wakes_before_normal() {
        let mutex = Mutex::new(0u32);

        let normal_waker = TestWaker::new();
        let nw = normal_waker.waker();
        let priority_waker = TestWaker::new();
        let pw = priority_waker.waker();

        // Hold the lock.
        let guard = mutex.try_lock().expect("should succeed");

        // Register a normal waiter first (back of queue).
        let mut normal_fut = pin!(mutex.lock());
        assert!(poll_once(normal_fut.as_mut(), &nw).is_pending());

        // Then register a prioritized waiter (front of queue).
        let mut priority_fut = pin!(mutex.lock_prioritized());
        assert!(poll_once(priority_fut.as_mut(), &pw).is_pending());

        // Release lock — prioritized waiter should be woken first.
        drop(guard);
        assert!(priority_waker.was_woken());
        assert!(!normal_waker.was_woken());

        let guard = match poll_once(priority_fut.as_mut(), &pw) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        drop(guard);

        // Now the normal waiter gets its turn.
        assert!(normal_waker.was_woken());
        match poll_once(normal_fut.as_mut(), &nw) {
            Poll::Ready(_) => {}
            Poll::Pending => panic!("expected Ready"),
        }
    }

    #[test_log::test]
    fn test_lock_prioritized_owned() {
        let mutex = Rc::new(Mutex::new(0u32));

        let normal_waker = TestWaker::new();
        let nw = normal_waker.waker();
        let priority_waker = TestWaker::new();
        let pw = priority_waker.waker();

        let guard = mutex.clone().try_lock_owned().expect("should succeed");

        // Normal waiter first.
        let mut normal_fut = pin!(mutex.clone().lock_owned());
        assert!(poll_once(normal_fut.as_mut(), &nw).is_pending());

        // Prioritized waiter second.
        let mut priority_fut = pin!(mutex.clone().lock_prioritized_owned());
        assert!(poll_once(priority_fut.as_mut(), &pw).is_pending());

        // Release — prioritized wakes first.
        drop(guard);
        assert!(priority_waker.was_woken());
        assert!(!normal_waker.was_woken());

        let guard = match poll_once(priority_fut.as_mut(), &pw) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        drop(guard);

        assert!(normal_waker.was_woken());
        match poll_once(normal_fut.as_mut(), &nw) {
            Poll::Ready(_) => {}
            Poll::Pending => panic!("expected Ready"),
        }
    }

    #[test_log::test]
    fn test_multiple_prioritized_lifo() {
        let mutex = Mutex::new(0u32);

        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        let guard = mutex.try_lock().expect("should succeed");

        // First prioritized waiter.
        let mut fut1 = pin!(mutex.lock_prioritized());
        assert!(poll_once(fut1.as_mut(), &w1).is_pending());

        // Second prioritized waiter (registered later -> pushed to front -> wakes first).
        let mut fut2 = pin!(mutex.lock_prioritized());
        assert!(poll_once(fut2.as_mut(), &w2).is_pending());

        // Release — most recently registered prioritized waiter wakes first (LIFO).
        drop(guard);
        assert!(waker2.was_woken());
        assert!(!waker1.was_woken());

        let guard = match poll_once(fut2.as_mut(), &w2) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        drop(guard);

        assert!(waker1.was_woken());
        match poll_once(fut1.as_mut(), &w1) {
            Poll::Ready(_) => {}
            Poll::Pending => panic!("expected Ready"),
        }
    }
}
