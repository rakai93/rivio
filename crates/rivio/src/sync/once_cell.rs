//! Async one-time initialization cell.
//!
//! [`OnceCell`] allows lazy one-time async initialization of a value that is then
//! shared immutably across tasks. If multiple tasks race to initialize the cell,
//! only one runs the initializer while the others wait.
//!
//! # Examples
//!
//! Shared async initialization across tasks:
//!
//! ```
//! use std::rc::Rc;
//!
//! use rivio::sync::OnceCell;
//!
//! #[rivio::main]
//! async fn main() {
//!     let cell = Rc::new(OnceCell::new());
//!     let cell2 = cell.clone();
//!
//!     let handle = rivio::spawn(async move {
//!         *cell2.get_or_init(|| async { 42 }).await
//!     });
//!
//!     let value = cell.get_or_init(|| async { 42 }).await;
//!     assert_eq!(*value, 42);
//!     assert_eq!(handle.await, 42);
//! }
//! ```
//!
//! Fallible initialization with retry on failure:
//!
//! ```
//! use rivio::sync::OnceCell;
//!
//! #[rivio::main]
//! async fn main() {
//!     let cell = OnceCell::new();
//!
//!     // First attempt fails
//!     let result: Result<&u32, &str> = cell.get_or_try_init(|| async {
//!         Err("not ready")
//!     }).await;
//!     assert!(result.is_err());
//!     assert!(cell.get().is_none());
//!
//!     // Second attempt succeeds
//!     let value = cell.get_or_try_init(|| async { Ok::<u32, &str>(7) }).await.unwrap();
//!     assert_eq!(*value, 7);
//! }
//! ```

use std::cell::Cell;
use std::cell::UnsafeCell;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::task::{Context, Poll};

use pin_project::{pin_project, pinned_drop};
use static_assertions::assert_not_impl_any;

use crate::sync::waiter::{WaiterList, WaiterNode, WaiterPoll};

/// Internal state of the cell.
#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    /// No value stored and no initialization in progress.
    Empty,
    /// An initializer future is currently running.
    Initializing,
    /// A value has been stored.
    Ready,
}

/// An async cell that can be written to only once.
///
/// `OnceCell` provides lazy one-time initialization with coordination for
/// concurrent async tasks. If multiple tasks call [`get_or_init`](OnceCell::get_or_init)
/// simultaneously, only one runs the initializer while the others park until
/// the value is available.
///
/// This type is `!Send` and `!Sync` — it uses no atomics and is designed for
/// single-threaded async code.
pub struct OnceCell<T> {
    value: UnsafeCell<MaybeUninit<T>>,
    state: Cell<State>,
    waiters: UnsafeCell<Option<WaiterList>>,
    _marker: PhantomData<*const ()>,
}

assert_not_impl_any!(OnceCell<()>: Send, Sync);

impl<T> OnceCell<T> {
    /// Creates a new empty `OnceCell`.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::sync::OnceCell;
    ///
    /// let cell: OnceCell<u32> = OnceCell::new();
    /// assert!(cell.get().is_none());
    /// ```
    pub const fn new() -> Self {
        Self {
            value: UnsafeCell::new(MaybeUninit::uninit()),
            state: Cell::new(State::Empty),
            waiters: UnsafeCell::new(None),
            _marker: PhantomData,
        }
    }

    /// Returns a reference to the stored value, or `None` if uninitialized.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::sync::OnceCell;
    ///
    /// let cell = OnceCell::new();
    /// assert_eq!(cell.get(), None);
    /// cell.set(42).unwrap();
    /// assert_eq!(cell.get(), Some(&42));
    /// ```
    pub fn get(&self) -> Option<&T> {
        if self.state.get() == State::Ready {
            // SAFETY: State is Ready so the value was previously initialized.
            // Single-threaded runtime guarantees no concurrent mutation.
            Some(unsafe { (*self.value.get()).assume_init_ref() })
        } else {
            None
        }
    }

    /// Sets the value if the cell is empty.
    ///
    /// Returns `Ok(())` if the value was stored, or `Err(value)` if the cell
    /// was already initialized or is currently being initialized.
    ///
    /// If tasks are waiting for initialization (e.g. because a prior
    /// [`get_or_try_init`](OnceCell::get_or_try_init) failed), they are woken.
    ///
    /// # Errors
    ///
    /// Returns `Err(value)` if the cell is already initialized or currently
    /// being initialized by another task.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::sync::OnceCell;
    ///
    /// let cell = OnceCell::new();
    /// assert!(cell.set(10).is_ok());
    /// assert_eq!(cell.get(), Some(&10));
    /// assert_eq!(cell.set(20), Err(20));
    /// ```
    pub fn set(&self, value: T) -> Result<(), T> {
        if self.state.get() != State::Empty {
            return Err(value);
        }
        // SAFETY: State is Empty so no concurrent writer exists.
        unsafe { (*self.value.get()).write(value) };
        self.state.set(State::Ready);
        self.waiters().wake_all();
        Ok(())
    }

    /// Consumes the cell and returns the stored value, or `None` if uninitialized.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::sync::OnceCell;
    ///
    /// let cell = OnceCell::new();
    /// cell.set(7).unwrap();
    /// assert_eq!(cell.into_inner(), Some(7));
    /// ```
    pub fn into_inner(self) -> Option<T> {
        if self.state.get() == State::Ready {
            // SAFETY: State is Ready, value is initialized.
            // Using ManuallyDrop to prevent the Drop impl from double-dropping.
            let this = std::mem::ManuallyDrop::new(self);
            // SAFETY: We own the cell, state is Ready, value is initialized.
            Some(unsafe { (*this.value.get()).assume_init_read() })
        } else {
            None
        }
    }

    /// Gets the value or initializes it with the given async closure.
    ///
    /// If multiple tasks call this concurrently, only one runs the initializer;
    /// the others wait until the value is available.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::sync::OnceCell;
    ///
    /// #[rivio::main]
    /// async fn main() {
    ///     let cell = OnceCell::new();
    ///     let value = cell.get_or_init(|| async { 42 }).await;
    ///     assert_eq!(*value, 42);
    /// }
    /// ```
    pub async fn get_or_init<F, Fut>(&self, f: F) -> &T
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = T>,
    {
        if let Some(value) = self.get() {
            return value;
        }
        self.init_slow(f).await
    }

    /// Gets the value or attempts to initialize it with the given fallible async closure.
    ///
    /// If the initializer fails, the cell remains uninitialized and one waiting
    /// task (if any) is woken to retry with its own closure.
    ///
    /// # Errors
    ///
    /// Returns the error produced by the initializer future if initialization fails.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::sync::OnceCell;
    ///
    /// #[rivio::main]
    /// async fn main() {
    ///     let cell = OnceCell::new();
    ///     let result: Result<&u32, &str> = cell.get_or_try_init(|| async {
    ///         Ok(99)
    ///     }).await;
    ///     assert_eq!(result, Ok(&99));
    /// }
    /// ```
    pub async fn get_or_try_init<F, Fut, E>(&self, f: F) -> Result<&T, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        if let Some(value) = self.get() {
            return Ok(value);
        }
        self.try_init_slow(f).await
    }

    /// Slow path for `get_or_init` — either performs initialization or waits.
    async fn init_slow<F, Fut>(&self, f: F) -> &T
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = T>,
    {
        loop {
            match self.state.get() {
                // SAFETY: State is Ready — value is initialized.
                State::Ready => return unsafe { self.get_value() },
                State::Empty => {
                    self.state.set(State::Initializing);
                    let guard = InitGuard { cell: self };
                    let value = f().await;
                    // SAFETY: State is Initializing — we are the sole writer.
                    unsafe { (*self.value.get()).write(value) };
                    self.state.set(State::Ready);
                    std::mem::forget(guard);
                    self.waiters().wake_all();
                    // SAFETY: We just wrote the value and set state to Ready.
                    return unsafe { self.get_value() };
                }
                State::Initializing => {
                    Wait::new(self).await;
                }
            }
        }
    }

    /// Slow path for `get_or_try_init` — either performs initialization or waits.
    async fn try_init_slow<F, Fut, E>(&self, f: F) -> Result<&T, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        loop {
            match self.state.get() {
                // SAFETY: State is Ready — value is initialized.
                State::Ready => return Ok(unsafe { self.get_value() }),
                State::Empty => {
                    self.state.set(State::Initializing);
                    let guard = InitGuard { cell: self };
                    match f().await {
                        Ok(value) => {
                            // SAFETY: State is Initializing — we are the sole writer.
                            unsafe { (*self.value.get()).write(value) };
                            self.state.set(State::Ready);
                            std::mem::forget(guard);
                            self.waiters().wake_all();
                            // SAFETY: We just wrote the value and set state to Ready.
                            return Ok(unsafe { self.get_value() });
                        }
                        Err(e) => {
                            // Guard drop resets state to Empty and wakes one waiter.
                            return Err(e);
                        }
                    }
                }
                State::Initializing => {
                    Wait::new(self).await;
                }
            }
        }
    }

    /// Returns a reference to the value, assuming state is `Ready`.
    ///
    /// # Safety
    ///
    /// The caller must ensure that the cell is in the `Ready` state.
    unsafe fn get_value(&self) -> &T {
        // SAFETY: Caller ensures state is Ready; value is initialized.
        unsafe { (*self.value.get()).assume_init_ref() }
    }

    /// Returns the waiter list, lazily initializing it on first access.
    fn waiters(&self) -> &WaiterList {
        // SAFETY: Single-threaded runtime — no concurrent access to this UnsafeCell.
        // The mutable dereference is instantaneous and not held across yield points.
        unsafe {
            let ptr = self.waiters.get();
            if (*ptr).is_none() {
                *ptr = Some(WaiterList::new());
            }
            (*ptr).as_ref().unwrap_unchecked()
        }
    }
}

impl<T> Drop for OnceCell<T> {
    fn drop(&mut self) {
        if self.state.get() == State::Ready {
            // SAFETY: State is Ready, value is initialized.
            unsafe { self.value.get_mut().assume_init_drop() };
        }
    }
}

impl<T: fmt::Debug> fmt::Debug for OnceCell<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("OnceCell");
        match self.get() {
            Some(value) => d.field("value", value),
            None => d.field("value", &"<uninitialized>"),
        };
        d.finish()
    }
}

impl<T> Default for OnceCell<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> From<T> for OnceCell<T> {
    fn from(value: T) -> Self {
        Self {
            value: UnsafeCell::new(MaybeUninit::new(value)),
            state: Cell::new(State::Ready),
            waiters: UnsafeCell::new(None),
            _marker: PhantomData,
        }
    }
}

/// Guard that resets the cell state if initialization is cancelled or fails.
///
/// Dropped normally when the initializer future is cancelled (task dropped) or
/// when `get_or_try_init` returns an error. Forgotten via [`std::mem::forget`]
/// on successful initialization.
struct InitGuard<'a, T> {
    cell: &'a OnceCell<T>,
}

impl<T> Drop for InitGuard<'_, T> {
    fn drop(&mut self) {
        self.cell.state.set(State::Empty);
        self.cell.waiters().wake_one();
    }
}

/// Future that waits for the cell to leave the `Initializing` state.
#[pin_project(PinnedDrop)]
struct Wait<'a, T> {
    cell: &'a OnceCell<T>,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

impl<T> Wait<'_, T> {
    fn new(cell: &OnceCell<T>) -> Wait<'_, T> {
        Wait {
            cell,
            node: WaiterNode::new(),
            terminated: false,
        }
    }
}

impl<T> Future for Wait<'_, T> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        match this.cell.waiters().poll_node(&this.node, cx) {
            WaiterPoll::Notified => {
                *this.terminated = true;
                Poll::Ready(())
            }
            WaiterPoll::Pending => Poll::Pending,
            WaiterPoll::Unregistered => {
                // Re-check state before registering — the initializer may have
                // completed between our caller's match and this poll.
                if this.cell.state.get() != State::Initializing {
                    *this.terminated = true;
                    return Poll::Ready(());
                }
                this.cell.waiters().register(&this.node, cx);
                Poll::Pending
            }
        }
    }
}

#[pinned_drop]
impl<T> PinnedDrop for Wait<'_, T> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated && this.cell.waiters().cancel(&this.node) {
            // We were notified but never consumed the notification.
            // If the cell is still empty (init failed and we were supposed to retry),
            // wake another waiter so it gets a chance.
            if this.cell.state.get() == State::Empty {
                this.cell.waiters().wake_one();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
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

    struct DropTracker(Rc<Cell<bool>>);

    impl Drop for DropTracker {
        fn drop(&mut self) {
            self.0.set(true);
        }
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

    fn poll_once<F: Future>(fut: &mut Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
        let mut cx = Context::from_waker(waker);
        fut.as_mut().poll(&mut cx)
    }

    #[test_log::test]
    fn test_new_is_empty() {
        let cell: OnceCell<u32> = OnceCell::new();
        assert_eq!(cell.get(), None, "new cell should be empty");
    }

    #[test_log::test]
    fn test_set_then_get() {
        let cell = OnceCell::new();
        assert!(cell.set(42).is_ok(), "set on empty cell should succeed");
        assert_eq!(cell.get(), Some(&42), "get should return the stored value");
    }

    #[test_log::test]
    fn test_set_twice_returns_err() {
        let cell = OnceCell::new();
        assert!(cell.set(1).is_ok());
        assert_eq!(
            cell.set(2),
            Err(2),
            "second set should return the rejected value"
        );
        assert_eq!(cell.get(), Some(&1), "original value should be unchanged");
    }

    #[test_log::test]
    fn test_into_inner() {
        let cell: OnceCell<u32> = OnceCell::new();
        assert_eq!(cell.into_inner(), None, "empty cell should return None");

        let cell = OnceCell::new();
        cell.set(7).unwrap();
        assert_eq!(
            cell.into_inner(),
            Some(7),
            "initialized cell should return the value"
        );
    }

    #[test_log::test]
    fn test_get_or_init_single() {
        let cell = OnceCell::new();
        let waker = TestWaker::new();
        let w = waker.waker();

        let mut fut = pin!(cell.get_or_init(|| async { 42 }));
        let result = poll_once(&mut fut, &w);
        assert_eq!(result, Poll::Ready(&42), "should complete with init value");
        assert_eq!(cell.get(), Some(&42));
    }

    #[test_log::test]
    fn test_get_or_init_already_set() {
        let cell = OnceCell::new();
        cell.set(10).unwrap();

        let waker = TestWaker::new();
        let w = waker.waker();

        let init_called = Cell::new(false);
        let mut fut = pin!(cell.get_or_init(|| {
            init_called.set(true);
            async { 99 }
        }));
        let result = poll_once(&mut fut, &w);
        assert_eq!(result, Poll::Ready(&10), "should return existing value");
        assert!(
            !init_called.get(),
            "initializer should not be called when value exists"
        );
    }

    #[test_log::test]
    fn test_get_or_init_concurrent_waiters() {
        let cell = OnceCell::new();
        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        let mut fut1 = pin!(cell.get_or_init(|| async { 42 }));
        let result1 = poll_once(&mut fut1, &w1);
        assert_eq!(result1, Poll::Ready(&42));

        // Second caller sees the value already set.
        let mut fut2 = pin!(cell.get_or_init(|| async { 99 }));
        let result2 = poll_once(&mut fut2, &w2);
        assert_eq!(
            result2,
            Poll::Ready(&42),
            "second caller should get existing value"
        );
    }

    #[test_log::test]
    fn test_get_or_init_waiter_parks_then_wakes() {
        let cell = OnceCell::new();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        // Simulate a yielding initializer by manually setting state to Initializing.
        cell.state.set(State::Initializing);

        // Task B tries to init — should park because state is Initializing.
        let mut fut2 = pin!(cell.get_or_init(|| async { 99 }));
        assert_eq!(
            poll_once(&mut fut2, &w2),
            Poll::Pending,
            "waiter should park"
        );

        // Initializer completes: store value, set Ready, wake all.
        // SAFETY: simulating what init_slow does after the future completes.
        unsafe { (*cell.value.get()).write(42) };
        cell.state.set(State::Ready);
        cell.waiters().wake_all();

        assert!(waker2.was_woken(), "waiter should have been woken");

        let result = poll_once(&mut fut2, &w2);
        assert_eq!(
            result,
            Poll::Ready(&42),
            "waiter should get the initialized value"
        );
    }

    #[test_log::test]
    fn test_get_or_try_init_success() {
        let cell = OnceCell::new();
        let waker = TestWaker::new();
        let w = waker.waker();

        let mut fut = pin!(cell.get_or_try_init(|| async { Ok::<u32, &str>(42) }));
        let result = poll_once(&mut fut, &w);
        assert_eq!(result, Poll::Ready(Ok(&42)));
        assert_eq!(cell.get(), Some(&42));
    }

    #[test_log::test]
    fn test_get_or_try_init_failure_allows_retry() {
        let cell = OnceCell::new();
        let waker = TestWaker::new();
        let w = waker.waker();

        // First attempt fails.
        {
            let mut fut = pin!(cell.get_or_try_init(|| async { Err::<u32, _>("oops") }));
            let result = poll_once(&mut fut, &w);
            assert_eq!(result, Poll::Ready(Err("oops")));
        }
        assert_eq!(
            cell.get(),
            None,
            "cell should remain empty after failed init"
        );

        // Retry succeeds.
        let mut fut = pin!(cell.get_or_try_init(|| async { Ok::<u32, &str>(7) }));
        let result = poll_once(&mut fut, &w);
        assert_eq!(result, Poll::Ready(Ok(&7)));
        assert_eq!(cell.get(), Some(&7));
    }

    #[test_log::test]
    fn test_get_or_try_init_failure_wakes_one() {
        let cell = OnceCell::new();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        // Simulate init in progress so waiter can register.
        cell.state.set(State::Initializing);

        // Waiter registers.
        let mut fut2 = pin!(cell.get_or_try_init(|| async { Ok::<u32, &str>(99) }));
        assert_eq!(poll_once(&mut fut2, &w2), Poll::Pending);

        // Simulated init failure: reset state, wake one.
        cell.state.set(State::Empty);
        cell.waiters().wake_one();

        assert!(
            waker2.was_woken(),
            "waiter should be woken after init failure"
        );

        // Waiter retries and succeeds.
        let result = poll_once(&mut fut2, &w2);
        assert_eq!(
            result,
            Poll::Ready(Ok(&99)),
            "woken waiter should succeed with its own init"
        );
    }

    #[test_log::test]
    fn test_set_wakes_waiters() {
        let cell = OnceCell::new();
        let waker = TestWaker::new();
        let w = waker.waker();

        // Put cell into Initializing state and register a waiter.
        cell.state.set(State::Initializing);
        let mut fut = pin!(cell.get_or_init(|| async { 99 }));
        assert_eq!(poll_once(&mut fut, &w), Poll::Pending);

        // Simulate init failure (reset to Empty) so set() can work.
        cell.state.set(State::Empty);
        // set() stores value and wakes all waiters.
        assert!(cell.set(55).is_ok());
        assert!(waker.was_woken(), "set should wake waiting tasks");

        // Waiter wakes and sees Ready.
        let result = poll_once(&mut fut, &w);
        assert_eq!(
            result,
            Poll::Ready(&55),
            "waiter should get value stored by set()"
        );
    }

    #[test_log::test]
    fn test_set_during_init_returns_err() {
        let cell = OnceCell::new();
        cell.state.set(State::Initializing);
        assert_eq!(cell.set(10), Err(10), "set during init should fail");
    }

    #[test_log::test]
    fn test_default_and_debug() {
        let cell: OnceCell<u32> = OnceCell::default();
        let debug = format!("{cell:?}");
        assert!(
            debug.contains("uninitialized"),
            "debug output should show uninitialized state"
        );

        cell.set(42).unwrap();
        let debug = format!("{cell:?}");
        assert!(debug.contains("42"), "debug output should show the value");
    }

    #[test_log::test]
    fn test_from_value() {
        let cell = OnceCell::from(42);
        assert_eq!(
            cell.get(),
            Some(&42),
            "OnceCell::from should be pre-initialized"
        );
    }

    #[test_log::test]
    fn test_cancelled_waiter_propagates_wakeup() {
        let cell = OnceCell::new();
        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        // Simulate init in progress.
        cell.state.set(State::Initializing);

        // Register two waiters.
        let mut fut2 = pin!(cell.get_or_init(|| async { 2 }));
        {
            let mut fut1 = pin!(cell.get_or_init(|| async { 1 }));
            assert_eq!(poll_once(&mut fut1, &w1), Poll::Pending);
            assert_eq!(poll_once(&mut fut2, &w2), Poll::Pending);

            // Init fails: reset to Empty, wake one (first waiter).
            cell.state.set(State::Empty);
            cell.waiters().wake_one();
            assert!(waker1.was_woken());
            assert!(!waker2.was_woken());

            // First waiter is cancelled (dropped without polling again).
            // Its Drop should propagate the wakeup to the second waiter.
        }

        assert!(
            waker2.was_woken(),
            "cancelled waiter should propagate wakeup"
        );
    }

    #[test_log::test]
    fn test_drop_runs_destructor() {
        let dropped = Rc::new(Cell::new(false));
        let cell = OnceCell::new();
        cell.set(DropTracker(dropped.clone())).ok();
        assert!(!dropped.get(), "should not be dropped yet");
        drop(cell);
        assert!(dropped.get(), "value should be dropped with the cell");
    }

    #[test_log::test]
    fn test_drop_uninit_does_not_drop_value() {
        let dropped = Rc::new(Cell::new(false));
        let _tracker = DropTracker(dropped.clone());
        let cell: OnceCell<DropTracker> = OnceCell::new();
        drop(cell);
        assert!(
            !dropped.get(),
            "uninit cell should not drop uninitialized value"
        );
    }
}
